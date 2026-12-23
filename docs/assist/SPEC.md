# Assist: ask the pipelines, with timestamped answers

Status: build spec for the `epic/assist` PRs (ASSIST-01 … ASSIST-10). Every PR in the epic codes
against this file and `de_assist/types.py`. Where this file and the code disagree, fix one of them
in the same PR; never leave them apart.

## Contents

1. What it does
2. Design decisions
3. Package layout and shared contracts
4. Evidence: data queries (D)
5. Evidence: analytics recipes and marts (M)
6. Evidence: documents (S)
7. The answer engine
8. The LangGraph workflow
9. The analysis store (`assist` schema)
10. API (`/api/v1/assist`)
11. Inspector pages
12. CLI, Airflow, compose, configuration
13. Tests and CI
14. PR plan and file ownership
15. What came from policy-intel
16. Model-written SQL (ASSIST-10)

---

## 1. What it does

A person asks a question about the E1 pipelines or their data ("how reliable was P1 this week?",
"why did the complaints load quarantine rows on 18 Dec?", "how did AED balances move last
quarter?"). The assistant answers from three kinds of evidence and stamps every answer with time:

| Label | Kind | What it is | Where it comes from |
|---|---|---|---|
| `D1…` | query | raw rows: the unprocessed numbers | a **named, read-only SQL query** over `ctl.*`, `gold.*`, quarantine (or, only when switched on, read-only SQL a model wrote, marked as such: §16) |
| `M1…` | mart | processed, analysed rows | an **analytics recipe** (Python) whose output is kept in an `analytics.*` mart |
| `S1…` | doc | passages from guides, runbooks, specs, contracts, DAG configs | hybrid search (dense + BM25) over the repo's docs in Qdrant |

Every evidence item carries an `AsOf`:

* `analysed_at`: when the read or the recipe ran (UTC);
* `data_as_of`: when the data it read was last written (the `ended_at` of the run that wrote it,
  or `max(_updated_at)`);
* `business_as_of`: the latest business time the data covers (replay clock, last `month_start`,
  last `quarter`), when that differs from wall-clock time;
* `run_ids`: the `ctl.run` ids the rows come from, so the Inspector can link both ways.

Every answer is saved as an **analysis** (`assist.analysis`) with its question, plan, evidence,
answer, checks, model, cost and the time it ran. Analyses can be listed by date, opened later
("what did we know on 18 Dec?"), re-run, and compared with the re-run.

Rules that never bend:

1. **No number comes from the model.** Every figure in an answer must appear in a cited D or M
   row (or, for counts like "3 steps", in a cited S passage). Arithmetic is done by recipes, in
   code. A claim with a figure the evidence does not hold is flagged (§7.4).
2. **Reads are read-only.** Queries run in a read-only transaction with a 10 s statement timeout
   through the Inspector's connection (`INSPECT_DSN`). Only recipe runs and the analysis store
   write, through `ASSIST_DSN`, whose role may write only to `assist.*` and `analytics.*`.
3. **PII stays masked.** Columns flagged `ctl.column_map.is_pii` are masked in every D, M and
   stored row unless `INSPECT_SHOW_PII=true` (same rule as the Inspector, `de_core.inspect.pii`).
4. **Abstain rather than guess.** No evidence that qualifies → `no_answer` without an LLM call.

## 2. Design decisions

| # | Decision | Why |
|---|---|---|
| D1 | Qdrant for documents, Postgres for everything else | Reuses policy-intel's tested store (named dense + sparse vectors, BM25 with IDF in Qdrant, version switching); the warehouse stays the single source for numbers |
| D2 | LLM through OpenRouter (OpenAI-compatible), embeddings through OpenAI `text-embedding-3-small` | Same providers and budget as policy-intel; both behind LlamaIndex so the config picks them |
| D3 | A fixed catalog of named queries first; model-written SQL only as a flagged fallback (§16) | Safe (read-only, reviewed SQL), testable, and the planner picks by name + params; ASSIST-10 adds text-to-SQL behind `ASSIST_FREE_SQL` (off by default) with the same guards and a mark on its rows |
| D4 | LlamaIndex for retrieval and generation, LangGraph for the workflow | Matches policy-intel (`rag_core`, `rag_chat`), so the code ports with small changes |
| D5 | Recipes are pure Python functions over query results | Deterministic, unit-testable without a database; the runner does all I/O |
| D6 | Mart rows are append-only per recipe run | History by `analysed_at` comes free; "latest" is a query, not an overwrite |
| D7 | Reuse a recipe result when its inputs have not changed | The fingerprint (recipe, version, params, each input's `data_as_of` and row hash) decides; re-running unchanged data writes nothing |
| D8 | Offline fakes for every provider | CI and unit tests need no API key and no network: `HashEmbedding`, `EvidenceEchoLLM`, a rule-based planner |
| D9 | `de_assist` is its own top-level package with its own extra (`assist`) | The engine (`de_core`) and the Inspector keep working without LlamaIndex/LangGraph installed |
| D10 | All epic PRs target `epic/assist` | No stacked branches; one final PR takes the epic to `main` |

## 3. Package layout and shared contracts

```
de_assist/
  __init__.py            version
  types.py               shared dataclasses and protocols (ASSIST-01; every PR codes against it)
  settings.py            environment (ASSIST-01)
  config.py              configs/assist.yaml -> AssistConfig (ASSIST-02)
  providers/             embeddings, llms, rerankers, fakes (ASSIST-02)
  store/                 qdrant.py, sparse.py, fusion.py (ASSIST-02)
  retrieval/             retriever.py, postprocessors.py (ASSIST-02)
  ingestion/             reader.py (md / yaml / sql), section_parser.py, indexer.py, corpus.py (ASSIST-02)
  data/                  catalog.py (named queries), executor.py, asof.py, masking.py (ASSIST-03)
  analytics/             recipe.py (decorator + registry), runner.py, marts.py,
                         recipes/*.py (ASSIST-04)
  answer/                engine.py, prompts.py, citations.py, figures.py, conversation.py,
                         trace.py (ASSIST-05)
  graph/                 state.py, planner.py, workflow.py (ASSIST-06)
  sql/                   schema.py, validate.py, executor.py, generate.py, golden.py:
                         model-written SQL (ASSIST-10, §16)
  db/                    store.py (analysis store over the assist schema) (ASSIST-06)
  api.py                 FastAPI router mounted by the Inspector (ASSIST-06)
  cli.py                 de-assist (ASSIST-01 stub, filled in ASSIST-08)
configs/assist.yaml      providers, Qdrant, retrieval, corpus globs, profiles (ASSIST-02)
migrations/versions/0005_assist.py            assist + analytics schemas, store tables (ASSIST-01)
migrations/versions/0006_analytics_marts.py   one table per recipe (ASSIST-04)
inspector/src/pages/assist/*                  Ask, Analyses, Analysis, Analytics (ASSIST-07)
```

`de_assist/types.py` (ASSIST-01) defines, and nothing else redefines:

* `AsOf(analysed_at, data_as_of, business_as_of, run_ids)`
* `QuerySpec`, `QueryResult`: a named query and one execution of it (`QueryResult.generated_sql`,
  optional, since ASSIST-10: set only on rows of model-written SQL)
* `RecipeSpec`, `MartResult`: a recipe and one (possibly reused) run of it
* `DocChunk`: one retrieved passage
* `Evidence(label, kind, query | mart | doc)`, with `as_of()`
* `PlanStep(kind, name, params, reason)`: one step the planner chose (`kind` `sql` since
  ASSIST-10)
* `Claim`, `Answer`, `AnswerStatus`: what the answer engine returns
* `Turn`: one earlier message of a conversation
* Protocols: `QueryRunner`, `RecipeRunner`, `DocSearch`, `Planner`, `Answerer`

Values inside `rows` are JSON-safe (`de_core.inspect.db.jsonable`): `Decimal` → `float`,
dates → ISO strings. Timestamps on the dataclasses are timezone-aware UTC `datetime`s.

## 4. Evidence: data queries (D)

### 4.1 The catalog

`de_assist/data/catalog.py` holds one `CatalogQuery` per query (its public part is the
`QuerySpec` of `types.py`; SQL, as-of SQL and PII pairs stay on the catalog entry). The SQL is a
Python string constant next to it (the wheel ships no `.sql` files) with psycopg `%(param)s`
placeholders, a single `SELECT`/`WITH`, no semicolons, no DDL/DML; a test parses every query and
refuses anything else. Each entry has:

| Field | Meaning |
|---|---|
| `name` | stable id the planner uses (`run_summary`) |
| `description` | one or two sentences the planner reads: what it answers, its grain |
| `params` | a pydantic model; common fields `pipeline_id`, `entity`, `since`, `until`, `as_of`, `limit` |
| `columns` | output columns, in order |
| `sources` | tables read (`ctl.run`, `gold.agg_complaint_month`) |
| `grain` | "one row per pipeline per day" |
| `as_of_sql` | SQL computing `data_as_of`, `business_as_of`, `run_ids` for the same params |
| `pii` | `(pipeline_id, entity)` pairs whose `is_pii` columns to mask, or none |

Common params: `pipeline_id`, `entity`, `since`, `until`, `days` (default 7: the window is
`[until - days, until]` when `since` is not given; `until` defaults to `as_of` or now), `as_of`,
`status`, `limit` (default 500, at most 50000). Time windows default to the last 7 days ending now; `as_of` (optional, any query with run history)
restricts reads to `started_at <= as_of` / `_updated_at <= as_of` so a question can be asked about
the past. SCD2 tables (P5 golden records) read the version valid at `as_of`.

### 4.2 Initial queries (ASSIST-03)

| Name | Grain | Reads | Columns |
|---|---|---|---|
| `pipelines_status` | pipeline | `ctl.pipeline`, last `ctl.run` per pipeline | pipeline_id, version, enabled, entities, last_run_id, last_status, last_return_code, last_started_at, last_ended_at, last_success_run_id, last_success_at, runs_in_window, failed_in_window |
| `run_list` | run | `ctl.run` (filters: pipeline, status, window, entity) | run_id, pipeline_id, status, return_code, started_at, ended_at, duration_s, rows_read, rows_written, rows_quarantined |
| `run_summary` | pipeline × status | `ctl.run` counts, rows read/written/quarantined, durations | pipeline_id, status, runs, rows_read, rows_written, rows_quarantined, total_duration_s, avg_duration_s, max_duration_s, first_started_at, last_started_at |
| `failed_steps` | failed step | `ctl.step_log` joined to `ctl.run` (message, return code) | run_id, pipeline_id, run_status, step_no, step, entity, return_code, message, started_at, ended_at |
| `step_durations` | run × step | `ctl.step_log` durations | run_id, pipeline_id, step_no, step, entity, status, started_at, ended_at, duration_s, run_duration_s |
| `quarantine_by_rule` | entity × rule × day | engine-layout quarantine tables listed in `ctl.pipeline_entity` (`failed_rules` unnested, day of `quarantined_at` in UTC) | pipeline_id, entity, rule, day, rows |
| `quarantine_sample` | quarantined row | newest rows of one quarantine table (`pipeline_id` + `entity` required, either layout), PII masked | pipeline_id, entity, quarantine_id, run_id, rule_id, failed_rules, status, quarantined_at, resolved_run_id, reason, row_data |
| `freshness` | pipeline × entity | `ctl.watermark`, last succeeded run that extracted or merged the entity | pipeline_id, entity, load_type, last_value, watermark_updated_at, last_success_run_id, last_success_at |
| `reconciliation` | run × entity × layer | `ctl.reconciliation` (mismatches first) | run_id, pipeline_id, entity, layer, row_count, amount_total, matches_source, checked_at |
| `observation_breaches` | run × entity × metric | `ctl.observation` where `breached` | run_id, pipeline_id, entity, metric, value, expected_low, expected_high, observed_at |
| `account_month` | month | `gold.agg_account_month` totals (never per account) | month_start, accounts, closing_balance_aed, avg_daily_balance_aed, credits_aed, debits_aed, transaction_count |
| `complaint_month` | product × month | `gold.agg_complaint_month` (over companies; `timely_pct` weighted by complaints) | product, month_start, complaints, timely_pct, disputed_count, with_narrative_count |
| `bank_quarter` | bank × quarter | `gold.bank_quarter` | quarter, bank_name, cert, assets_aed, deposits_aed, net_income_aed, assets_qoq_change_pct |
| `dubai_mortgage_month` | area × month | `gold.agg_dubai_mortgage_month` | area_name, month_start, mortgage_count, mortgage_value_aed, avg_mortgage_value_aed, sales_count, mortgage_to_sales_ratio |
| `match_metrics` | match run × metric | `ctl.match_metrics` (P5) | run_id, pipeline_id, run_status, started_at, ended_at, metric, value, previous_value, breached |

Query-specific params: `reconciliation.mismatches_only`, `observation_breaches.metric`,
`complaint_month.product`, `bank_quarter.cert` / `quarter` (`2024Q1`),
`dubai_mortgage_month.area_name`, `match_metrics.metric` / `breached_only`. Params a query does
not use (for example `pipeline_id` on a gold query) are accepted and ignored; unknown names are
refused. `status` means the run status on ctl queries, the step status on `step_durations`, the
latest run's status on `pipelines_status` and the quarantine status on quarantine queries.

Windows: ctl queries filter run start times (default the 7 days before `until`); gold queries
filter business time (month, quarter) and only when `since`/`until` are given (`days` is
ignored); `quarantine_sample` filters `quarantined_at` only when given; `freshness` has no
window.

History: `ctl.run`, `ctl.watermark`, quarantine `status` and gold rows are updated in place.
`as_of` hides runs that started (gold rows written) later but cannot bring back older values: a
run still going at `as_of` shows its final status, a watermark that moved later shows `null`,
a gold row rewritten later is hidden. Each description says so for its rows.

A query whose source table does not exist (a pipeline not deployed) returns an empty result with
`missing_sources` set; it is not an error. `quarantine_by_rule` reads every engine-layout table
that exists and reports missing tables only when none could be read. API-layout quarantine
tables (P2) keep only the first rule a row broke, so `quarantine_by_rule` does not read them.

### 4.3 Execution

`executor.run_query(conn, name, params, *, show_pii=False, now=None) -> QueryResult`
(autocommit connection):

1. validate params with the spec's model (unknown names → `UnknownQuery`; bad params →
   `QueryParamsError`; both subclass `DataQueryError`);
2. run inside `de_core.inspect.db.read_only(conn)` with the 10 s timeout;
3. mask PII columns (and PII keys inside JSON values); convert values: `numeric` → `int` when
   whole else `float`, times and dates → ISO strings, the rest via `jsonable`;
4. run `as_of_sql` for `data_as_of`, `business_as_of`, `run_ids` (over every row in scope, not
   only the rows returned); `analysed_at` = the database's transaction start;
5. fetch `limit + 1` rows and return at most `limit` (`truncated` is set when there were more;
   `row_count` is the number returned). Recipes pass a large `limit` (their inputs must be
   complete); the analysis store keeps at most 500 rows per source and the prompt shows 50.

`QueryResult.params` holds the validated params (defaults included) with the window actually
read in `since`/`until`, so running them again reads the same window. `sql_sha256` is the sha256
of the query text as run (identifiers rendered), so a stored analysis records exactly what ran.
`CatalogQueryRunner(dsn, *, show_pii=False, pool=None)` is the `QueryRunner`; `from_env()` reads
`INSPECT_DSN` and `INSPECT_SHOW_PII`.

## 5. Evidence: analytics recipes and marts (M)

### 5.1 A recipe

```python
from de_assist.analytics.recipe import RecipeParams, recipe


class Params(RecipeParams):  # pydantic; every field has a default; as_of is inherited
    days: int = 30
    pipeline_id: str | None = None


@recipe(
    name="run_reliability_daily",
    version="1",
    mart="analytics.run_reliability_daily",
    inputs={
        "runs": ("run_list", lambda p, at: p.query_params(days=p.days, pipeline_id=p.pipeline_id))
    },
    key=("pipeline_id", "day"),
    columns=("pipeline_id", "day", "runs", ...),  # declared once; equals the table (tested)
    schedule="daily",  # "weekly", or None: run only on demand
    params=Params,  # optional: defaults to the annotation of `params`
    description="Success rate and p50/p95 duration per pipeline per day.",
)
def run_reliability_daily(
    inputs: Mapping[str, QueryResult], params: Params
) -> list[dict[str, Any]]: ...  # pure: no I/O, no clock, no randomness
```

* Inputs are named queries (§4); the runner fetches them, the function only computes.
  `params.query_params(...)` drops `None` values and adds `as_of` and `limit=50000` (inputs must
  be complete: a truncated input fails the run). The input function gets `(params, at)`: `at` is
  `as_of` when set, else the time the run started, so a recipe can derive a business-time window
  without reading the clock in the recipe function.
* The function returns rows as dicts whose keys are exactly the mart's recipe columns; the key
  columns must be non-null and unique. Checked at run time before anything is written.
* `version` changes whenever the computation changes; old rows keep their version.
* `time_sensitive=True` (only `freshness_sla`): the output measures against the time the inputs
  were read (floored to the hour, or `as_of`), so that hour is part of the fingerprint.
* `registry()`, `get(name)`, `specs()` (the catalog) import `de_assist.analytics.recipes` on first
  use.

### 5.2 The runner

`runner.run_recipe(name, params, *, query_runner, write_dsn, triggered_by, analysis_id=None,
reuse=True, row_cap=500, now=None) -> MartResult`; `CatalogRecipeRunner(query_runner, write_dsn)`
implements the `RecipeRunner` protocol.

1. fetch every input through the `QueryRunner` (read-only connection); a failing query raises
   `RecipeInputError` before anything is written;
2. `fingerprint = sha256(name, version, canonical params JSON, for each input: data_as_of,
   sql_sha256, sha256 of its canonical rows JSON)`;
3. `reuse` and a succeeded `assist.recipe_run` with the same fingerprint exists → return its rows
   read back from the mart (`reused=True`, `as_of` of that run); no run and no rows are written,
   but that run's `last_checked_at` is set to the call's clock (never moved back) and its
   `reuse_count` incremented, in a short transaction of its own (a failure there is logged and
   the reuse still returns; ASSIST-09, migration 0007);
4. otherwise insert `assist.recipe_run` (status `running`, with `inputs`, `data_as_of`,
   `business_as_of`, `run_ids`) and commit; a truncated input fails the run; compute; then in one
   transaction insert the rows with the standard columns and set `succeeded`, `rows_written`,
   `ended_at`. Any error rolls the rows back, sets `failed` with the error text and raises
   `RecipeError`;
5. `data_as_of` of the run = the oldest known input `data_as_of` (the result is only as fresh as
   its stalest input; an input with no `data_as_of`, i.e. empty or missing source, is left out;
   `None` when none is known); `business_as_of` likewise; `run_ids` = sorted union of the inputs'
   run ids, the newest 500 kept;
6. `MartResult.rows` holds at most `row_cap` rows (`truncated` set), `row_count` is the run's
   total. Values read back equal fresh ones: numerics as `float`, dates and timestamps as ISO
   (UTC).
7. `analysis_id` is stored only when that analysis already exists (the workflow saves it last;
   `analysis_source.recipe_run_id` is the link that always holds).

`inputs` (jsonb) per input name: `name` (query), `params`, `row_count`, `truncated`,
`analysed_at`, `data_as_of`, `business_as_of`, `sql_sha256`, `rows_sha256`, `missing_sources`.

`triggered_by` is one of `ui`, `api`, `cli`, `airflow`, `agent`.

`run_scheduled(*, query_runner, write_dsn, triggered_by="airflow"|"cli", now=None, names=None)`
runs, with default params, every recipe whose schedule is due: `daily` when it has no succeeded
run (default params hash) in the last 20 h, `weekly` in the last 6.5 days, measured from
`greatest(started_at, last_checked_at)` of that run (`due(schedule, started_at, now,
last_checked_at)`), so a reuse on unchanged data counts as a run. A failure does not stop the
others; each recipe gets an outcome `ran`, `reused`, `not_due` or `failed`.

### 5.3 Marts

One table per recipe in schema `analytics`, created by migration 0006 (ASSIST-04). Standard
columns first, then the recipe's columns:

```sql
recipe_run_id   bigint      NOT NULL REFERENCES assist.recipe_run ON DELETE CASCADE,
analysed_at     timestamptz NOT NULL,
data_as_of      timestamptz,
business_as_of  timestamptz,
recipe_version  text        NOT NULL,
params_hash     char(64)    NOT NULL,
<recipe columns>,
PRIMARY KEY (recipe_run_id, <key columns>)
```

A test compares each recipe's declared columns with the table in a migrated database.
"Latest result" = rows of the newest succeeded `recipe_run` for that recipe and params hash.

Pruning (ASSIST-09): `marts.prune_runs(conn, *, older_than, now, execute=False) -> PruneReport`
deletes the `assist.recipe_run` rows that started before `now - older_than`, that no
`assist.analysis_source.recipe_run_id` cites and that are not the newest succeeded run of their
(recipe, params hash); failed runs that old go too, and mart rows by `ON DELETE CASCADE`. A dry
run by default; the report has the cutoff, run and mart-row counts per recipe and the run ids.
CLI `de-assist recipes prune`, and the second task of `e1_analytics_daily`.

### 5.4 Initial recipes (ASSIST-04)

| Recipe | Key | Columns (after the standard ones) | Inputs | Schedule |
|---|---|---|---|---|
| `run_reliability_daily` | pipeline_id, day | runs, succeeded, failed, skipped, success_rate, p50_duration_s, p95_duration_s, rows_written, rows_quarantined | `run_list` | daily |
| `step_duration_profile` | pipeline_id, step | runs, p50_s, p95_s, max_s, share_of_run_pct | `step_durations` | daily |
| `quarantine_trend` | pipeline_id, entity, rule, day | rows, change_vs_prev_day_pct, share_of_entity_pct | `quarantine_by_rule` | daily |
| `freshness_sla` | pipeline_id, entity | last_success_at, lag_hours, sla_hours, breached | `freshness` | daily |
| `reconciliation_health` | pipeline_id, entity | runs_checked, mismatches, mismatch_rate, last_mismatch_run_id | `reconciliation` | daily |
| `account_balance_trend` | month_start | accounts, closing_balance_aed, mom_change_pct, avg_daily_balance_aed, credits_aed, debits_aed | `account_month` | daily |
| `complaint_trend` | product, month_start | complaints, timely_pct, mom_change_pct, rolling_3m_avg | `complaint_month` | daily |
| `bank_quarter_movers` | quarter, cert | cert, bank_name, assets_aed, assets_qoq_change_pct, rank_by_change | `bank_quarter` | weekly |

Percentages (`*_pct`, `success_rate`, `mismatch_rate`) are 0–100 rounded to 2 places; durations
in seconds rounded to 1; money in AED rounded to 2; hours and averages to 2. Rounding is half-up
on the decimal reading and happens in the recipe, so the figure the answer cites is the stored
one. Percentiles interpolate linearly between closest ranks (numpy's default). A ratio with a zero
or missing denominator, and a change without a previous period, is `None`. Each recipe module's
docstring states its exact rules (which runs count, what a gap means).

`bank_quarter_movers` is keyed by `cert`, not `bank_name`: several FDIC banks share a name. It
keeps the latest `quarters` (4) and, per quarter, the `top` (25) risers and fallers (`top=0`:
all). The gold queries ignore `days` and filter business time only through `since` / `until`,
so it always passes an explicit `since` (a date): its own `since` param, else the first day of
the quarter `quarters` quarters before the quarter of `until`, `as_of` or the run start
(`quarters + 1` quarters; `quarters` is at most 8 so ~4,500 banks a quarter stay under the
50,000-row input limit). `freshness_sla` uses `sla_hours` 26 with `sla_overrides`
(`e1_p2_fdic`: 170). The monthly business recipes (`account_balance_trend`, `complaint_trend`)
read the whole history unless `since` / `until` (dates) are given: they are small aggregates, and
business time (the Berka replay) can be far from wall-clock time.

## 6. Evidence: documents (S)

### 6.1 Corpus

From `configs/assist.yaml` (`corpus.include` / `exclude` globs, repo-relative). The first group
whose glob matches a file decides its kind, so the groups are listed narrow first:

| source_kind | Globs |
|---|---|
| `runbook` | `docs/e1/runbooks/**/*.md` |
| `guide` | `docs/guide/**/*.md`, `README.md` |
| `contract` | `contracts/**/*.yaml`, `specs/**/contract.yaml` |
| `dag` | `airflow/config/dags/*.yaml` |
| `spec` | `specs/**/*.yaml` (pipeline, quality, code maps), `specs/**/*.md`, `docs/**/SPEC*.md`, `docs/e1/**/*.md` |

The data contracts live in `contracts/e1/*.odcs.yaml` (not `e1/contracts/`); rule ids such as
`D01a` live in `specs/**/quality.yaml`, so all spec YAML is indexed. Images, hidden folders and
files over 1 MB are excluded.

### 6.2 Parsing and chunking

* Markdown: a block per heading / paragraph / table / code fence; the section path is the heading
  trail ("Getting started › 3. Start Postgres"). Tables are split by rows with the header row
  repeated (policy-intel rule 3), so a column is never separated from its label.
* YAML: one block per top-level key; a list of mappings (entities, columns, rules) one block per
  item, section path = key trail (`entities › transaction › columns`).
* Chunking: `SectionAwareNodeParser` from policy-intel (heading starts a chunk, token budget,
  overlap within a section, tiny sections carried forward).

### 6.3 Index and store

* `PolicyVectorStore` → `DocStore`: one Qdrant collection per index fingerprint (embedding model,
  dims, reader version, chunking, effective tokenizer, sparse encoder version), named dense +
  sparse vectors, IDF on sparse, chunks written inactive → counted → activated, old versions of
  the file deactivated in the same call (kept, inactive, for tracing old analyses). Points are
  written with the Qdrant client directly (not LlamaIndex's `QdrantVectorStore`, which needs an
  async client and cannot share one in-memory local store with a sync one).
* The collection name searches use is an alias over a physical collection; `--rebuild` fills a
  new physical collection and switches the alias only when every file succeeded.
* Payload per chunk: `text`, `doc_key` (path), `doc_version` (sha256 of the file), `source_kind`,
  `section`, `title`, `commit_sha` (git `HEAD` at index time, when available), `indexed_at`,
  `is_active`, `chunk_index`, `token_count`, and the embedding provenance (`embed_*`,
  `index_fingerprint`).
* `de-assist index` indexes changed files only (content hash) and, on a full run, deactivates
  documents whose file left the corpus; `--rebuild` starts a new collection.
* Tokens are counted with tiktoken when its encoding file is available, else estimated from words
  (the offline profile always estimates: no download in tests).

### 6.4 Retrieval

`DocRetriever` (policy-intel `PolicyRetriever`): `hybrid` by default (dense + BM25 in parallel,
RRF fusion), every stage kept for the trace; with `retrieval.route_identifiers` (default on) a
question holding an identifier goes to sparse alone: a table (`gold.fact_transaction`, `ctl.run`),
a DAG or pipeline id (`e1_berka_daily`, `e1_p1_core_banking`, `P1`), a run id (`run 123`), a rule
id (`D01a`). Optional reranker (off by default). The BM25 tokenizer keeps such identifiers whole
and also emits their parts.

`de_assist.retrieval.search.DocIndex` is the `DocSearch`: `search(text, top_k, source_kinds)` →
`DocChunk`s; `search_with_trace(...)` → `(chunks, trace)` with the dense / sparse / fused /
reranked rankings, the routing and what the selector dropped; `last_search_trace()`;
`index(paths=None, rebuild=False)` → `IndexReport`; `stats()` for `/health`. Built by
`build_doc_index(config, settings, qdrant_client=None)`.

## 7. The answer engine

### 7.1 Evidence block

Evidence is labelled in order D1…, M1…, S1… and rendered for the prompt:

* D / M: name, params, `analysed_at`, `data_as_of`, `business_as_of`, then the rows as a compact
  pipe table (at most 50 rows per item in the prompt; the stored analysis keeps up to 500);
* S: document, section, text.

Each item is one `<evidence label="D1" kind="query|mart|doc" ...>` block; the question follows
the last block as `Question: ...` (after `Asked as of: ...` when the question is about a past
time). Rendering is deterministic, so the prompt's sha256 identifies it.

### 7.2 Output

The prompt (versioned in `answer/prompts.py`, `answer.v1`) asks for JSON:

```json
{"status": "answered | partial | no_answer",
 "answer": "short answer with [D1] style labels",
 "claims": [{"text": "...", "sources": ["D1", "M2"]}]}
```

### 7.3 Citation validation (policy-intel `citations.py`)

Unknown labels are removed; a claim left without sources is dropped; with no valid claim the
status becomes `no_answer`. Sources shown to the user are built from the evidence, never from
model text.

### 7.4 Figure check (`answer/figures.py`)

For every claim, every number it prints (integers, decimals, percentages, money; thousands
separators, `%`, `AED`/`USD` and `K`/`M`/`bn` normalised; dates, times, labels and identifiers
like `P1` excluded) must equal a value in one of the claim's cited D/M rows (the cell rounded to
the figure's own printed precision, so `91.7%` matches `91.67`; percentages compare to the cell
as is, 0–100; an unsigned figure also matches a negative cell) or appear in a cited S passage.
Only the rows shown in the prompt count; the item's `params` and `row_count` count as cells.
Figures in the answer text that no claim prints are checked against all used labels. A claim
that fails is kept, marked `issues=["unsupported_figure:<n>"]`, and the answer status becomes
`flagged`. The checks block of the trace lists every figure and where it was found (label, row,
column), or the uncited label it was found in instead.

### 7.5 Trace

One JSON document per answer (policy-intel `trace.py`, "full" form): question, standalone
question, plan, every evidence item with its `AsOf`, retrieval stages (dense / sparse / fused
rankings), the rendered prompt and its sha256, the raw model output, validation and figure
checks, usage (tokens, cost), timings per node.

## 8. The LangGraph workflow

```
condense ─► plan ─► gather ─► analyse ─► answer ─► check ─► save ─► END
                                 │                            ▲
                                 └──── no evidence ───────────┘ (status no_answer, no LLM call)
```

| Node | Does |
|---|---|
| `condense` | follow-up → standalone question (policy-intel `conversation.condense`; skipped with no history, and offline: the evidence-echo LLM cannot rewrite) |
| `plan` | LLM (`plan.v1`, JSON) picks up to 6 steps from the query catalog, the recipe catalog and doc searches, with params; every step validated against its spec (unknown name, params the model refuses, duplicates, over `max_steps`); invalid steps dropped with a reason. `RulePlanner` (keywords → steps) is the offline planner (planner model `fake`) and the fallback when the LLM fails or leaves no valid step (`planner.fallback_to_rules`). A re-run replays the stored plan instead |
| `gather` | runs query steps (D, `asyncio.to_thread`) and doc searches (S) concurrently; a query whose source is not deployed (`missing_sources`, no rows) is not evidence and is listed as skipped; an empty result from a table that exists is evidence |
| `analyse` | runs recipe steps (M): reuse when the fingerprint matches, else run, `triggered_by="agent"`; with `allow_recipe_runs` false the newest stored result for the same params hash is cited, else the step is skipped with a reason. Then labels the evidence D1…, M1…, S1… |
| `answer` | the answer engine (§7; it runs the figure check of §7.4 itself) |
| `check` | gathers every check in one block: the engine's citations and figures, the planner and the steps it dropped, skipped steps, step errors, each evidence item (`reused` for M), the evidence time stamps |
| `save` | writes `assist.analysis` + `assist.analysis_source` (+ conversation messages) in one transaction |

Steps: `{"kind": "query"|"recipe"|"docs"|"sql", "name", "params", "reason"}` (`sql`: §16.6). A docs step's name is the
search text; its only params are `top_k` (1–20, default `retrieval.top_k`) and `source_kinds`.
The plan stores params as planned; the requested `as_of` is added to every query and recipe step
at run time (a step's own `as_of` wins). A failing step is recorded in `errors` (node, step,
error) and the workflow goes on; a failing node falls back (empty plan, no evidence, an `error`
answer) and is recorded too; only a failing save raises.

State (`graph/state.py`): question, conversation_id, history, as_of, allow_recipe_runs,
allow_sql (ASSIST-10), kind (`ask` | `rerun`), rerun_of, fixed_plan, plan, plan_outcome,
queries, docs, searches, marts, created_recipe_runs, skipped, sql_runs and sql_usage
(ASSIST-10), evidence, answer, generation, checks, timings (ms per node, merged), errors (appended), analysis_id, record. The graph is compiled once per `Assistant` and
runs without a checkpointer: conversations are persisted by the store, and an in-memory
checkpointer would keep every state for the life of the process.

`build_assistant(config, settings, *, query_runner=None, recipe_runner=None, doc_index=None,
llm=None, planner_llm=None, store=None)` → `Assistant` with `await ask(question, *,
conversation_id=None, as_of=None, allow_recipe_runs=None)`, `await rerun(analysis_id)` (the
stored plan and `requested_as_of` replayed now, saved with `rerun_of`, outside any conversation)
and `compare(a, b)`; each returns the stored `AnalysisRecord`.

## 9. The analysis store (`assist` schema)

Migration 0005 (ASSIST-01) creates schemas `assist` and `analytics` and:

```sql
assist.conversation  (conversation_id uuid PK, title text, created_at, updated_at)
assist.message       (conversation_id, seq, role user|assistant, text, analysis_id NULL, created_at; PK (conversation_id, seq))
assist.analysis      (analysis_id uuid PK, conversation_id NULL, question, standalone_question,
                      status answered|partial|no_answer|flagged|error, answer jsonb, plan jsonb,
                      checks jsonb, trace jsonb, requested_as_of timestamptz NULL,
                      analysed_at timestamptz, data_as_of_min, data_as_of_max, business_as_of_max,
                      model, prompt_version, config_hash, latency_ms, tokens_in, tokens_out,
                      cost_usd numeric(10,6), rerun_of uuid NULL REFERENCES assist.analysis, error text)
assist.analysis_source (analysis_id, label, kind query|mart|doc, name, params jsonb,
                      columns text[], rows jsonb, row_count, truncated, analysed_at, data_as_of,
                      business_as_of, run_ids bigint[], recipe_run_id NULL, doc_key, doc_version,
                      section, commit_sha, text; PK (analysis_id, label))
assist.recipe_run    (recipe_run_id bigint identity PK, recipe, version, params jsonb, params_hash,
                      fingerprint char(64), status running|succeeded|failed, triggered_by,
                      analysis_id NULL, started_at, ended_at, analysed_at, data_as_of,
                      business_as_of, run_ids bigint[], inputs jsonb, rows_written, error,
                      last_checked_at timestamptz NULL, reuse_count integer >= 0 DEFAULT 0)
```

`last_checked_at` and `reuse_count` come from migration 0007 (ASSIST-09): the last time a call
found the inputs unchanged and reused the run, and how many calls did.

Indexes: `analysis(analysed_at DESC)`, GIN on `analysis_source(run_ids)` (runs → analyses),
`recipe_run(recipe, params_hash, started_at DESC)`, `recipe_run(fingerprint) WHERE status='succeeded'`.

`db/store.py` (`AnalysisStore`, over `ASSIST_DSN`):

* An ask without `conversation_id` starts a conversation (title = the question); with one it
  continues it (unknown id → not found). Each analysis adds two messages: the question and the
  answer (with `analysis_id`).
* Sources: D/M rows keep columns, rows (at most `answer.store_rows`, `truncated` set when cut),
  params as run (`QueryResult.params`, with the window), `AsOf`, `run_ids`; M also
  `recipe_run_id`; S keeps `doc_key`, `doc_version`, `section`, `commit_sha`, `text`, with params
  `{chunk_id, source_kind, score}` and `analysed_at` = the chunk's `indexed_at`.
* `analysed_at` is when the ask started; `data_as_of_min/max`, `business_as_of_max` come from
  `answer.trace.as_of_summary`; tokens and cost add condense, plan and answer calls.
* Recipe runs: `analysis_source.recipe_run_id` is the link that always holds. In the same
  transaction the store sets `recipe_run.analysis_id` on the runs the analysis computed itself
  (not on reused ones, which keep the analysis that ran them first).
* List filters: `q` (ILIKE on the question), `status`, `pipeline_id` (sources with
  `params.pipeline_id`, or a question naming the id or its alias `P1`/`P5`), `run_id`
  (`run_ids @> ARRAY[...]`), `from`/`to` on `analysed_at`, paging.

Re-run: a new analysis with `rerun_of` set. Compare: sources pair by kind + name + params without
the resolved window (`since`/`until`; documents by doc and section), in label order when a key
repeats; per pair `data_as_of`/`business_as_of`/`analysed_at` then vs now, row counts, and for
D/M rows a cell-level diff on the key columns (marts: the recipe key; queries: a declared key,
else the first column) → added / removed / changed rows with old → new cells (each list capped
at 200, counts exact, `partial` when a side was truncated); documents report a changed version
or passage.

## 10. API (`/api/v1/assist`)

Mounted into the Inspector app by `de_core.inspect.api.create_app` when `de_assist` imports and
`ASSIST_ENABLED` is true; same error envelope and `X-API-Key` rule as `/api/v1/inspect`. The
`Assistant` is built once in the app's lifespan (queries through the Inspector's read-only pool,
store and recipe runs through a pool on `ASSIST_DSN`); when the build fails the Inspector still
runs and assist routes answer 503 `UNAVAILABLE` with the reason. Error codes:
`BAD_REQUEST` 400, `UNAUTHORIZED` 401, `NOT_FOUND` 404 (unknown analysis, conversation, query,
recipe, recipe run), `RECIPE_FAILED` 500, `DB_UNAVAILABLE` / `UNAVAILABLE` 503.

| Method | Path | Body / query | Returns |
|---|---|---|---|
| GET | `/health` | | Qdrant, index (collection, chunks, last indexed), LLM configured, planner, store reachable |
| POST | `/ask` | `{question, conversation_id?, as_of?, allow_recipe_runs?, allow_sql?}` | analysis (§9 shape, sources inline, trace) |
| GET | `/analyses` | `q, status, pipeline_id, run_id, from, to, page, page_size` | paged list (id, question, status, analysed_at, data_as_of range, source count) |
| GET | `/analyses/{id}` | | analysis with sources, trace, re-runs |
| POST | `/analyses/{id}/rerun` | | new analysis |
| GET | `/analyses/{id}/compare/{other}` | | per-source diff |
| GET | `/conversations/{id}` | | messages with analysis ids |
| GET | `/queries` | | catalog (name, description, grain, params JSON schema, columns, sources) |
| POST | `/queries/{name}/run` | `{params}` (optional) | `QueryResult` (raw numbers, no LLM) |
| GET | `/recipes` | | catalog + latest run per recipe |
| POST | `/recipes/{name}/run` | `{params, reuse?: true}` (optional) | `MartResult` (`triggered_by="ui"` with header `X-Assist-Caller: ui`, else `"api"`) |
| GET | `/recipes/{name}/runs` | `page, page_size` | recipe runs, newest first |
| GET | `/marts/{recipe}` | `recipe_run_id` (default: latest), `page, page_size` | mart rows of one run, with the run |
| GET | `/sql/schema` | `refresh` | the schema context of model-written SQL (§16.7; 404 while it is off) |
| POST | `/sql/generate` | `{question, as_of?}` | the model's SQL, checked, not run (§16.7) |
| POST | `/sql/run` | `{sql, question?, as_of?}` | `QueryResult` of checked SQL (§16.7) |

A recipe run object (in `/recipes` `latest_run`, `/recipes/{name}/runs`, `/marts/{recipe}` `run`)
has the `assist.recipe_run` columns of §9: `recipe_run_id, recipe, version, params, params_hash,
fingerprint, status, triggered_by, analysis_id, started_at, ended_at, analysed_at, data_as_of,
business_as_of, run_ids, inputs, rows_written, error`, and since ASSIST-09 (additive)
`last_checked_at` (ISO or null) and `reuse_count` (integer).

`from`/`to` take a date (the whole UTC day) or a timestamp (inclusive); `page_size` is capped at
200. `run_id` filter on `/analyses` uses `analysis_source.run_ids`; the Run report page calls it.

## 11. Inspector pages (ASSIST-07)

New nav group **Assist**:

* **Ask** (`/ask`): question box, `as of` picker, "allow recipe runs" toggle; the answer with
  `[D1]` chips; each source as a card: D/M rows as a small table (and a line/bar chart when the
  rows have a date/month column), S as a quoted passage with a link; every card shows
  `analysed_at`, `data_as_of`, `business_as_of` and run links. Follow-up questions continue the
  conversation.
* **Analyses** (`/analyses`): list with filters (text, status, pipeline, date range); row →
  report.
* **Analysis** (`/analyses/:id`): answer, sources, plan, checks (figures and where each was
  found), trace stages, usage; buttons **Re-run** and **Compare** (with its re-runs).
* **Analytics** (`/analytics`, `/analytics/:recipe`): recipe catalog with last run, schedule,
  freshness (from the later of `analysed_at` and `last_checked_at`, as the schedule counts); a recipe page with params form, **Run** button, run history, and the mart rows of the
  chosen run (history picker by `analysed_at`) with a chart.
* **Raw numbers** (`/analytics/queries`): the query catalog; run one with a params form and see
  the `QueryResult` rows and their `as_of` (the unprocessed numbers, no LLM).
* **Compare** (`/analyses/:a/compare/:b`): summary, per-source match, as-of changes, row diffs.
* Run report: an "Analyses citing this run" panel (hidden when assist answers 404 or 503).
* Without assist (404) or with assist unavailable (503 / health `unavailable`) every page shows
  an empty state that names `ASSIST_ENABLED` or the startup error. The pages load as their own
  chunks; the client is `inspector/src/api/assist.ts`; with `VITE_FIXTURES=1` the GETs read
  `inspector/src/fixtures/assist/*.json` and POSTs are refused. The fixtures are captured from a
  live Inspector (`python3 inspector/scripts/make_fixtures.py --assist --dsn <demo db>`). S links
  go to `VITE_REPO_URL` (build time; default the upstream GitHub repo).

## 12. CLI, Airflow, compose, configuration

`de-assist` (Typer; root options `--profile`, `--config`, `--qdrant-path DIR` for Qdrant local
mode on disk, so offline commands share one index):

| Command | Does |
|---|---|
| `index [PATHS]... [--rebuild] [--dry-run] [--json]` | index the corpus (or the given files) |
| `ask "question" [--as-of T] [--no-recipe-runs] [--conversation ID] [--json]` | one analysis, printed with each source's label and time stamps |
| `queries list` / `queries run NAME [--param k=v]... [--json]` | the catalog / raw numbers |
| `recipes list` / `recipe run NAME [--param k=v]... [--no-reuse]` / `recipe run --scheduled [--triggered-by airflow\|cli]` | recipes |
| `analyses list [--since] [--until] [--status] [--run-id] [--pipeline] [--search]` / `analyses show ID` | stored analyses |
| `recipes prune [--older-than-days 90] [--execute] [--json]` | prune old uncited, superseded recipe runs (§5.3); dry run by default |
| `db grant-writer --role NAME [--password-env VAR] [--execute] [--dsn] [--owner]` | print, or apply as the owner, the writer role's grants (`de_assist/db/grants.py`) |
| `health [--json]` | config, keys, Qdrant and the index, the read database, the store, `sql` |
| `sql schema` / `sql ask "q" [--as-of] [--run/--no-run]` / `sql run "SELECT …"` / `sql eval [--golden] [--canned]` | model-written SQL (§16.7, §16.8); usage error 64 while it is off |

`--param` values are JSON when they parse, else text. `--as-of` takes a timestamp (UTC when it has
no zone) or a date, meaning the end of that UTC day. Exit statuses follow the repo
(`de_core.cli_support`): 0 done, including `partial`, `no_answer` and `flagged` answers, and a
reader that closed the pipe early (`| head`); 4 an
`error` analysis, a failed recipe or indexed file, `health` not ok, a configuration error; 64 a
usage error (bad option or param, unknown name or id, no DSN). There is no exit 1 for a failure:
1 means "succeeded with quarantine" in this repo.

Airflow: `airflow/config/dags/e1_analytics_daily.yaml` calls
`de_assist.cli.scheduled_recipes(triggered_by="airflow")` (the same work as `recipe run
--scheduled`, returning 0 or 4) daily at 09:00 Asia/Dubai, after the P1 and P2 daily DAGs; its
second task `prune_recipe_runs` (`de_assist.cli.prune_recipe_runs(older_than_days=90,
execute=True)`) runs after it. A fixed
time, not their assets: the factory's asset list means all of them, so one failed load would
stop the marts that report it. The Airflow image copies `de_assist` (base dependencies only).

Compose: `docker-compose.assist.yml` overlay adds `qdrant` (port 6333, volume `qdrantdata`) and
the assist variables and the `EXTRAS=api,assist` build arg for the `inspector` service.

Environment (`.env.example`): `ASSIST_ENABLED`, `ASSIST_DSN`, `ASSIST_CONFIG`, `QDRANT_URL`,
`QDRANT_API_KEY`, `OPENROUTER_API_KEY`, `OPENAI_API_KEY`, `ASSIST_PROFILE` (`default` |
`offline`), `ASSIST_FREE_SQL` (model-written SQL, §16; unset: `sql.enabled`, false), `ASSIST_TOKENIZER` (`words`: never load tiktoken; otherwise one process-wide load
attempt, remembered on failure), `ASSIST_WRITER_PASSWORD` (the writer role's password) and, in
the Airflow compose, `AIRFLOW_ASSIST_DSN`.

`configs/assist.yaml` profiles: `default` (OpenRouter LLM, OpenAI embeddings, Qdrant at
`QDRANT_URL`) and `offline` (`HashEmbedding`, `EvidenceEchoLLM`, `RulePlanner`, Qdrant in-memory
local mode); tests and CI use `offline`. The file has `base` (shared sections: qdrant, retrieval,
reranker, chunking, corpus, answer, planner, analytics) and `profiles.<name>` deep-merged over it;
every value is also a built-in default, so a missing file still loads. `AssistConfig.config_hash()`
is the sha256 of the resolved config (no secrets: keys are named by env var). `EvidenceEchoLLM`
reads evidence rendered as `<evidence label="D1" ...>…</evidence>` blocks followed by
`Question: …` and answers in the §7.2 JSON shape.

Write access: create a role for `ASSIST_DSN` with `USAGE, CREATE` on `assist` and `analytics`,
`SELECT, INSERT, UPDATE, DELETE` on their tables and `USAGE, SELECT, UPDATE` on their sequences
(default privileges for tables and sequences added later), nothing else. One source:
`de_assist/db/grants.py`, applied by `de-assist db grant-writer` and, in the Airflow compose, by
`airflow-init` after `engine db upgrade` (the analytics tasks then write as `assist_writer`):
[operations manual section 19.1](../guide/operations-manual.md#191-the-assist_dsn-role).

## 13. Tests and CI

* Unit tests per module under `tests/assist/`, offline profile, no network.
* Database tests use the `pg_dsn` fixture (temporary Postgres), `engine db upgrade`, and the
  Inspector demo data builder (`de_core.inspect.demo`) for realistic `ctl`/`gold` rows.
* Qdrant tests use `QdrantClient(location=":memory:")`; where local mode lacks a feature the
  test is marked `qdrant_server` and runs in the CI `assist` job against a `qdrant/qdrant`
  service container.
* CI: `pip install -e ".[dev,api,assist]"` in lint and tests jobs; coverage adds `de_assist`;
  mypy strict covers `de_assist`.

## 14. PR plan and file ownership

All PRs target `epic/assist`. A PR touches only the files it owns; shared files are pre-set in
ASSIST-01 so parallel PRs never edit the same lines.

| PR | Wave | Owns |
|---|---|---|
| ASSIST-01 Spec + scaffolding | 0 | this file, `de_assist/{__init__,types,settings,cli}.py`, migration 0005, `pyproject.toml`, `.env.example`, CI install lines |
| ASSIST-02 Retrieval core | 1 | `config.py`, `configs/assist.yaml`, `providers/`, `store/`, `retrieval/`, `ingestion/`, `tests/assist/retrieval/` |
| ASSIST-03 Data queries | 1 | `data/`, `tests/assist/data/` |
| ASSIST-04 Recipes + marts | 1 | `analytics/`, migration 0006, `tests/assist/analytics/` |
| ASSIST-05 Answer engine | 2 | `answer/`, `tests/assist/answer/` |
| ASSIST-06 Workflow, store, API | 2 | `graph/`, `db/`, `api.py`, the mount in `de_core/inspect/api.py`, `tests/assist/graph/`, `tests/assist/api/` |
| ASSIST-07 Inspector pages | 3 | `inspector/src/pages/assist/`, nav entries, Run report panel, `inspector/src/api/assist.ts` |
| ASSIST-08 Running it | 3 | `cli.py` (full), `docker-compose.assist.yml`, the DAG yaml, Makefile targets, CI `assist` job, `docs/guide/assist-user-guide.md`, operations manual section |
| ASSIST-09 Fixes | 4 | known issues A4, A5, A6, A8, A10: migration 0007, `analytics/marts.py` pruning, `db/grants.py`, the tokenizer loader, `de_core/cli_support.py`, the Airflow compose init step, `VITE_REPO_URL`, client tests, captured fixtures |
| ASSIST-10 Model-written SQL | 5 | `de_assist/sql/`, the `sql` config section, the `sql` step kind in `types.py` / `planner.py` / `workflow.py` / `state.py`, prompts `answer.v2` / `plan.v2` / `sql.v1`, the `/sql/*` routes and `allow_sql`, `de-assist sql`, the Inspector's badge, toggle and Write SQL tab, `tests/assist/sql/` (§16) |

## 15. What came from policy-intel

| Here | From policy-intel | Changed |
|---|---|---|
| `store/qdrant.py`, `store/sparse.py`, `store/fusion.py` | `rag_core/store/*` | policy payload fields (publisher, audiences, source_scope) removed; `source_kind`, `commit_sha` added |
| `retrieval/retriever.py`, `postprocessors.py` | `rag_core/retrieval/*` | code routing matches tables, DAG ids, run ids, rule ids |
| `ingestion/section_parser.py`, `indexer.py`, `reader.py` | `rag_core/ingestion/*` | Markdown and YAML readers replace PDF/DOCX extraction; corrections files dropped |
| `providers/*` | `rag_core/providers/*` | as is (OpenRouter via OpenAI-like) |
| `answer/citations.py`, `answer/engine.py` | `rag_core/generation/citations.py`, `query_engine.py` | authority, facts, journeys removed; D/M/S labels; ~400 lines instead of ~930 |
| `answer/figures.py` | `rag_core/trace.py` (`_figures`, `output_checks`) | checks against table cells, not only text |
| `answer/trace.py`, `answer/conversation.py` | `rag_core/trace.py`, `generation/conversation.py` | `AsOf` on every evidence block |
| `graph/workflow.py`, `db/store.py` | `rag_chat/graph.py`, `rag_chat/store.py` | plan / gather / analyse nodes added; Postgres `assist` schema instead of the lab store |

Not brought: PDF/OCR/vision extraction, web crawl, authority/conflicts/departments/journeys,
fact sheets, approvals, ratings, refinements, `rag_agents`, `rag_lab`, the Streamlit console,
identity/rate-limit middleware, the hash-chained audit log.

## 16. Model-written SQL (ASSIST-10)

When no named query or recipe fits a question, Assist may write its own read-only SQL. It is a
fallback, **off by default** (`sql.enabled: false`; `ASSIST_FREE_SQL=true` turns it on,
`ASSIST_FREE_SQL=false` off, whatever the file says). Every rule of §1 still holds: reads are
read-only with the statement timeout, PII is masked, every item is time-stamped and every figure
is checked. Its rows are D evidence, marked as model-written, because a model, not a reviewer,
wrote the query.

### 16.1 Config (`sql` in `configs/assist.yaml`, `SqlConfig`)

| Key | Default | Meaning |
|---|---|---|
| `enabled` | false | `ASSIST_FREE_SQL` overrides it when set |
| `allow` | `gold.*`, `analytics.*`, `ctl.pipeline`, `ctl.pipeline_entity`, `ctl.run`, `ctl.step_log`, `ctl.watermark`, `ctl.reconciliation`, `ctl.observation`, `ctl.match_metrics` | `schema.table` or `schema.*`; never `src`, `bronze`, `silver`, `quarantine`, `assist`, `gov` unless listed; system catalogs never (refused by the config and the validator) |
| `limit` | 500 (1..5000) | rows a query returns |
| `prompt_version` | `sql.v1` | |
| `max_attempts` | 2 | the first try and one repair after a rejection or a database error |
| `deny_functions` | `pg_sleep*`, `pg_read_*`, `pg_ls_*`, `pg_stat_file`, `pg_file_*`, `lo_*`, `dblink*`, `set_config`, `current_setting`, `pg_terminate_backend`, `pg_cancel_backend`, `pg_reload_conf`, `pg_rotate_logfile`, `pg_advisory*`, `pg_try_advisory*`, `txid_*`, `pg_current_xact_id*`, `pg_export_snapshot`, `pg_notify`, `nextval`, `setval`, `currval`, `lastval`, `query_to_*`, `cursor_to_*`, `table_to_*`, `schema_to_*`, `database_to_*`, `pg_*` | glob patterns; `validate.ALWAYS_DENIED` is denied whatever the list says |
| `schema_ttl_s` | 600 | the schema context's cache |
| `llm` | unset | the SQL model; unset: the planner model (`AssistConfig.sql_model`) |

The section is in `config_hash`, so turning it on changes the hash stamped on analyses.

### 16.2 Schema context (`sql/schema.py`)

`schema_context(conn, cfg)` (inside `read_only`) lists every allowed relation that exists, is
not a partition and the read role may `SELECT` (`has_table_privilege`): columns and types,
descriptions (`e1.catalog.columns` first, then the recipe registry for marts, `CTL_DESCRIPTIONS`,
`ctl.column_map` for silver, Postgres comments), PII flags (`ctl.column_map.is_pii` per layer as
`de_core.inspect.pii`, plus `e1.catalog` classification `pii`), the primary key, join hints
(foreign keys; `_run_id` / `run_id` → `ctl.run`, `pipeline_id` → `ctl.pipeline`, `*_sk` → the
table keyed by it) and `pg_class.reltuples`. `text()` is the compact, deterministic form the
prompt carries (standard mart columns once). Cached per process by (allow + deny lists,
database) for `schema_ttl_s`. `FreeSqlRunner.schema()`, `GET /sql/schema`, `de-assist sql schema`.

### 16.3 Validation (`sql/validate.py`, sqlglot, postgres dialect)

`check_sql(text, allow, deny_functions, tables) -> Validation(ok, sql, tables, problems)`;
`validate_sql` raises `SqlRejected(problems)` (a `DataQueryError`). Rules, each with its own
reason: exactly one statement; a `SELECT` / `WITH` / set operation; no DML, DDL, `COPY`, `SET`,
transaction or command node anywhere (CTEs included); no `INTO`; no `FOR UPDATE` / `SHARE`; no
denied or schema-qualified function; every table schema-qualified (or a CTE name), not three-part,
not a system catalog, in `allow` and (when `tables` is given) existing. The normalised SQL is the
checked tree rendered back (comments dropped) and checked again; it is what runs, wrapped as
`SELECT * FROM (<sql>) AS q LIMIT <limit + 1>` (`wrap_limit`).

### 16.4 Execution (`sql/executor.py`)

`run_sql(conn, sql, config=, question=, as_of=, show_pii=, timeout=)` and `FreeSqlRunner(
CatalogQueryRunner, SqlConfig)` (`schema()`, `check(sql)`, `run(sql, question=, as_of=)`): the
query runner's connection (pool or DSN), `de_core.inspect.db.read_only` with its statement
timeout, `to_json_value`. Result: a `QueryResult` with `name="free_sql"`, `params` =
`{question?, as_of?, sql, tables, limit, masked}`, `sql_sha256` of the normalised SQL,
`generated_sql` = the normalised SQL, and `AsOf(analysed_at = transaction start, data_as_of =
the oldest last-written time over the tables read: max(_updated_at) for gold, max(analysed_at)
for analytics, max(ended_at) of the ctl.run rows in scope (the output's run ids, else all) for
ctl tables, each up to as_of; run_ids = distinct values of an output column run_id / _run_id,
newest 200; business_as_of = the latest month_start or quarter in the rows, else none)`.

PII: an output column is masked when its sqlglot lineage (qualified against the schema context,
through CTEs and subqueries) reaches a PII column of a referenced table, except through
`count(...)`. When it cannot be traced (qualify or lineage fails, the output count differs, two
outputs share a name) an output column is masked when its name equals a PII name of a referenced
table. PII keys inside JSON values are masked as for the named queries. `INSPECT_SHOW_PII`
masks nothing. Known limits: known issue A12.

### 16.5 Writing (`sql/generate.py`, prompt `sql.v1`)

`SqlWriter(llm, config=)` renders `build_sql_prompt(question, schema=, now=, as_of=, limit=,
previous=)`: the schema context, the question, the current time, the as-of time with its rule
(ctl runs `started_at <=`, gold `_updated_at <=`, analytics `analysed_at <=`), and the rules
(allowed tables, schema-qualified names, explicit columns, arithmetic in SQL, few rows, PII only
when needed, gold/analytics before ctl for business questions). Reply `{"sql", "explanation"}`;
an empty `sql` means "cannot answer". `write_and_run(question, writer=, runner=, as_of=,
max_attempts=, run=True) -> SqlOutcome` loops write → check → run, feeding a rejection or the
database's error back as `<previous_attempt>` (one repair by default); a failing model call is
not repaired. `replay(question, sql, runner=)` runs stored SQL again (re-runs). Offline:
`ScriptedSqlLLM(script)` (question words → SQL, a list per attempt); the offline profile uses it
over `OFFLINE_SCRIPT`.

### 16.6 Workflow

* `StepKind` gains `sql`: `name` is the question the SQL must answer, params only `sql` (set by
  the workflow to the SQL that ran, so a re-run replays it) and `as_of`.
* `validate_steps(..., allow_sql=False)` drops an `sql` step unless allowed, keeps at most one,
  and drops it when the plan also has a query or recipe step (it is the fallback only).
* `LLMPlanner` uses `plan.v2` (the `sql` kind as a last resort) when SQL is allowed, `plan.v1`
  otherwise. `RulePlanner` never plans it, except through its test hook `sql_hook`.
* `gather` runs `sql` steps with the others: `write_and_run` (or `replay` for a stored SQL);
  the result is a D item after the named queries; `no_sql` / rejected → `skipped_steps`,
  database / model failures → `step_errors`; never a crash. Each outcome (attempts, SQL,
  problems, errors, usage) goes to `trace.sql`; its tokens count in the analysis' usage.
* `Assistant.ask(..., allow_sql=None)`: default `sql.enabled`; `True` while off raises
  `SqlUnavailable`. Re-runs allow it when it is on, else the step is skipped.
* The evidence block of a model-written item is `<evidence label="D2" kind="query"
  name="free_sql" generated="true">` with a first line `sql: <the SQL on one line>` (params
  without `sql`). `AnswerEngine` then uses `answer.v2` (answer.v1 plus: such rows are less
  certain; say so when citing them); answers without one stay on `answer.v1`. The figure check
  reads its rows like any D item's; numbers in the SQL text are never cells.
* `checks.evidence[]` entries of such items carry `generated: true` (others unchanged).

### 16.7 API, CLI, pages

* `GET /health` adds `sql: {enabled, model?, prompt_version?, limit?, allow?}`.
* `POST /ask` takes `allow_sql` (400 when true while off).
* `GET /sql/schema` → `SchemaContext.as_dict()`; `POST /sql/generate {question, as_of?}` →
  `{question, sql, explanation, valid, problems, tables, attempts, model, prompt_version}`
  (written and checked, a rejection repaired, nothing run); `POST /sql/run {sql, question?,
  as_of?}` → `QueryResult` JSON plus `generated_sql` (a rejection or a database error is 400
  `BAD_REQUEST`, `rejected: ...` / `database: ...`). All three answer 404 `NOT_FOUND` with
  "model-written SQL is off ..." while it is off.
* `de-assist ask --sql/--no-sql`; `de-assist sql schema [--refresh]`, `sql ask "q" [--as-of]
  [--run/--no-run] [--json]` (exit 0 when it ran or the model said it cannot answer, 4 when
  rejected or failed), `sql run "SELECT …" [--as-of] [--json]` (64 when rejected or refused by
  the database), `sql eval [--golden PATH] [--canned] [--only ID] [--min-accuracy PCT]
  [--json]`. Every `sql` command is a usage error (64) while it is off.
* Inspector: D cards of `free_sql` show a **Model-written SQL** badge, the question, the check
  note (tables, limit, masked columns) and the SQL in a collapsible block with Copy; the plan
  table and the trace show the `sql` step and every attempt. Ask shows an "Allow model-written
  SQL" toggle when health says it is on; Raw numbers gets a **Write SQL** tab (`?tab=sql`):
  question → Generate → editable SQL → Run → rows and their as-of.

### 16.8 Accuracy check

`tests/assist/sql/golden.yaml`: questions over the Inspector demo database (ctl and gold only,
which every demo build fills the same way), each with the expected rows and a canned query.
`sql/golden.py`: `load_golden`, `compare_rows` (multiset unless `ordered`, columns matched by
value in any order with extra columns allowed unless `exact_columns`, numbers rounded to
`decimals`, default 2), `run_eval(golden, writer=, runner=, canned=, only=) -> EvalReport`
(accuracy, mean attempts, failures, tokens, cost). CI runs the canned queries offline
(validator + executor + comparison); `de-assist sql eval` runs the real model with keys.
