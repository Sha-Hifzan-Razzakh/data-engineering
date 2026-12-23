# Assist user guide

Assist answers questions about the E1 pipelines and their data ("how reliable was P1 this
week?", "why did the complaints load quarantine rows on 18 Dec?", "how did AED balances move last
quarter?") and stamps every answer with time. It reads three kinds of evidence: raw rows from
named read-only queries, processed rows from analytics recipes kept in `analytics.*` marts, and
passages from the repo's docs found by hybrid search in Qdrant. Every answer is stored as an
**analysis** with its question, plan, evidence, checks, model and cost, so it can be listed,
opened again, re-run and compared later.

It has four parts: the `de_assist` package (installed with the `assist` extra), the `de-assist`
command, the `/api/v1/assist` routes the Pipeline Inspector mounts when `ASSIST_ENABLED=true`,
and the Assist pages in the Inspector app. The scheduled recipes also run from Airflow
(`e1_analytics_daily`). This guide shows how to set it up with both profiles, index the docs, ask
questions (now and about the past), read raw numbers and marts, run recipes on demand and on a
schedule, what each page is for (with screenshots), every API route and CLI command, how numbers are checked, and
what to do when something goes wrong.

The design, with every response shape, is [docs/assist/SPEC.md](../assist/SPEC.md). Operations
(database role, reindexing, the schedule, Qdrant backups, cost) are in the
[operations manual](operations-manual.md#19-assist). The Inspector itself is in the
[Inspector user guide](inspector-user-guide.md).

## Contents

1. [How it fits together](#1-how-it-fits-together)
2. [Evidence and its time stamps](#2-evidence-and-its-time-stamps)
3. [Setting it up](#3-setting-it-up)
4. [Indexing the docs](#4-indexing-the-docs)
5. [Asking questions](#5-asking-questions)
6. [Asking about the past](#6-asking-about-the-past)
7. [Raw numbers and marts](#7-raw-numbers-and-marts)
8. [Recipes and schedules](#8-recipes-and-schedules)
9. [Stored analyses](#9-stored-analyses)
10. [The pages](#10-the-pages)
11. [In Docker](#11-in-docker)
12. [CLI reference](#12-cli-reference)
13. [API reference](#13-api-reference)
14. [How numbers are checked](#14-how-numbers-are-checked)
15. [Troubleshooting](#15-troubleshooting)
16. [Model-written SQL](#16-model-written-sql)

---

## 1. How it fits together

```mermaid
flowchart LR
  subgraph callers[Callers]
    cli[de-assist CLI]
    pages[Inspector pages<br/>/inspect/#/ask …]
    dag[Airflow<br/>e1_analytics_daily]
  end
  subgraph wf[Workflow: LangGraph]
    direction LR
    condense --> plan --> gather --> analyse --> answer --> check --> save
  end
  api[/api/v1/assist<br/>in de-inspect serve/]
  pages --> api --> wf
  cli --> wf
  dag -->|recipe run --scheduled| recipes
  gather -->|named queries, read-only,<br/>INSPECT_DSN| pg[(Postgres<br/>ctl, gold, quarantine)]
  gather -->|dense + BM25| qd[(Qdrant<br/>doc chunks)]
  analyse --> recipes[recipes<br/>Python, pure]
  recipes -->|inputs: named queries| pg
  recipes -->|rows + run record,<br/>ASSIST_DSN| marts[(analytics.*<br/>assist.recipe_run)]
  save -->|ASSIST_DSN| store[(assist.analysis<br/>assist.analysis_source)]
  answer -->|evidence only| llm[LLM<br/>OpenRouter or offline fake]
```

- **condense** turns a follow-up into a standalone question (skipped without history and
  offline).
- **plan** picks up to 6 steps: named queries (D), recipes (M) and doc searches (S). The LLM
  planner's steps are checked against the catalogs; the rule planner (keywords to steps) is the
  offline planner and the fallback.
- **gather** runs the queries (each in a read-only transaction with a 10 s statement timeout)
  and the doc searches. **analyse** runs or reuses the recipes.
- **answer** sends only the labelled evidence to the model and gets back claims with labels.
  **check** verifies every label and every figure. **save** writes the analysis and its sources
  in one transaction.
- No evidence at all: the answer is `no_answer` and no model is called.

Rules that never bend: no number comes from the model (every figure must be in a cited row or
passage, section 14); reads are read-only; PII stays masked unless `INSPECT_SHOW_PII=true`; and
Assist abstains rather than guesses.

---

## 2. Evidence and its time stamps

| Label | Kind | What it is | Where it comes from |
|---|---|---|---|
| `D1`, `D2`, … | `query` | Raw rows: the unprocessed numbers | One of 15 named, reviewed SQL queries over `ctl.*`, `gold.*` and quarantine (`de-assist queries list`) |
| `M1`, `M2`, … | `mart` | Processed rows: rates, percentiles, trends, ranks | An analytics recipe (Python) whose output is kept in `analytics.<recipe>` (`de-assist recipes list`) |
| `S1`, `S2`, … | `doc` | Passages from guides, runbooks, specs, contracts, DAG configs | Hybrid search (dense + BM25, fused with RRF) over the indexed corpus in Qdrant |

Every D and M item carries an **as-of** block; the analysis keeps the range over its evidence:

| Field | Meaning |
|---|---|
| `analysed_at` | When the read or the recipe ran (UTC). For an S passage, when its chunk was indexed |
| `data_as_of` | When the data read was last written: the `ended_at` of the run that wrote it, or `max(_updated_at)`. A mart is as fresh as its stalest input |
| `business_as_of` | The latest business time the data covers (the Berka replay clock, the last `month_start` or `quarter`), when that differs from wall-clock time. Berka is replayed history, so P1 data says 2021 while it was written today |
| `run_ids` | The `ctl.run` ids the rows come from, so the Inspector links runs and analyses both ways |
| `requested_as_of` | (analysis) The past time the question was asked about, if any (section 6) |
| `data_as_of_min` / `data_as_of_max`, `business_as_of_max` | (analysis) The range over all its D and M evidence |

An S passage also keeps the document's `doc_version` (sha256 of the file), the `commit_sha` at
index time and the passage text itself, so an old analysis still shows what it quoted after the
docs change.

---

## 3. Setting it up

### 3.1 Install

```bash
make assist-install          # pip install -e ".[dev,api,assist]"
```

The `assist` extra brings LlamaIndex, LangGraph, the Qdrant client and the provider packages.
Without it the engine and the Inspector work as before; `de-assist` and `/api/v1/assist` need it.
`make install` stays `.[dev,api]`.

### 3.2 The database

Migrations 0005 to 0007 create the `assist` schema (conversations, messages, analyses and their
sources, recipe runs) and the `analytics` schema (one mart per recipe). Bring the warehouse to
the head:

```bash
engine db upgrade --dsn "$E1BANK_DSN"
```

Assist uses two connections:

- **`INSPECT_DSN`** (else `E1BANK_DSN`) for every read: the Inspector's read-only DSN. Queries
  run inside `READ ONLY` transactions even when the role could write.
- **`ASSIST_DSN`** (else `E1BANK_DSN`) for the analysis store and the recipe marts. In production
  this is a role that may write only `assist.*` and `analytics.*`:
  `de-assist db grant-writer --role assist_writer --password-env ASSIST_WRITER_PASSWORD --execute`
  creates and grants it (the SQL is in the
  [operations manual](operations-manual.md#191-the-assist_dsn-role)).

### 3.3 Profiles

`configs/assist.yaml` has a `base` section and two profiles; `ASSIST_PROFILE` (or `--profile`)
picks one.

| | `default` | `offline` |
|---|---|---|
| Answer and planner model | OpenRouter, `z-ai/glm-5.3` (`OPENROUTER_API_KEY`) | `EvidenceEchoLLM`: answers by echoing the evidence it is given, in the answer JSON shape |
| Planner | LLM planner, rule planner as fallback | Rule planner (keywords to steps) |
| Embeddings | OpenAI `text-embedding-3-small`, 1536 dims (`OPENAI_API_KEY`), cached on disk in `~/.cache/de_assist` | `HashEmbedding`, 256 dims, deterministic |
| Qdrant | A server at `QDRANT_URL` | In memory, in the process (`--qdrant-path DIR` keeps it on disk) |
| Token counting | tiktoken (one download attempt per process; `ASSIST_TOKENIZER=words` skips it) | Word estimate (no download) |
| Use it for | Real answers | Tests, CI, demos, trying it without keys |

The offline profile needs no key and no network, and runs the same workflow, checks and store.
Its answers are mechanical (the echo model restates evidence); everything else, including the
numbers in the D and M sources, is real.

Every value in the YAML is also a built-in default, so a missing file still loads. The
`config_hash` of the resolved config (no secrets: providers name the env var that holds their
key) is stored on every analysis.

### 3.4 Settings

| Variable | Default | Meaning |
|---|---|---|
| `ASSIST_ENABLED` | `false` | Mount `/api/v1/assist` in the Inspector (`de-inspect serve`) |
| `ASSIST_DSN` | `E1BANK_DSN` | Writes `assist.*` and `analytics.*` |
| `INSPECT_DSN` | `E1BANK_DSN` | Reads (shared with the Inspector) |
| `INSPECT_SHOW_PII` | `false` | Unmask PII columns in D, M and stored rows |
| `ASSIST_CONFIG` | `configs/assist.yaml` in the repo | Providers, retrieval, corpus, answer, planner settings |
| `ASSIST_PROFILE` | `default` | `default` or `offline` |
| `QDRANT_URL`, `QDRANT_API_KEY` | none | Qdrant server (default profile) |
| `OPENROUTER_API_KEY` | none | The LLM (default profile) |
| `OPENAI_API_KEY` | none | Document and question embeddings (default profile) |
| `INSPECT_API_KEY` | none | When set, every `/api/...` call, assist included, needs `X-API-Key` |
| `ASSIST_FREE_SQL` | unset (`sql.enabled`: false) | `true`: when no named query or recipe fits, Assist may write its own read-only SQL ([section 16](#16-model-written-sql)); `false` turns it off whatever the config says |
| `ASSIST_TOKENIZER` | unset | `words`: never load tiktoken; tokens are counted and documents chunked by a word estimate (an index chunked this way is a different collection) |
| `ASSIST_WRITER_PASSWORD` | `assist_writer` in `.env.example` | Password `de-assist db grant-writer --password-env ASSIST_WRITER_PASSWORD` sets on the writer role; the Airflow compose logs in with it |
| `DE_DEBUG` | unset | `1` prints tracebacks from `de-assist` |

`de-assist` takes three root options that override the environment for one call: `--profile`,
`--config` and `--qdrant-path`.

**tiktoken.** Where token counts matter (the default profile's chunking, and usage estimates
when a model reports none) Assist uses tiktoken's `cl100k_base`, which tiktoken downloads on
first use. The process tries that once: when the download is refused it logs
`tiktoken unavailable (...): estimating tokens from words for the rest of this process` and uses
the word estimate from then on, without trying again. On a host without network access set
`ASSIST_TOKENIZER=words` to skip it from the start; chunking by words gives a different index
fingerprint, so the default profile then fills its own collection.

### 3.5 Qdrant

The default profile needs a Qdrant server:

```bash
docker run -d --name qdrant -p 6333:6333 -v qdrantdata:/qdrant/storage qdrant/qdrant:v1.21.0
export QDRANT_URL=http://localhost:6333
```

or the compose overlay (section 11). Collections are named after what made their vectors:
`assist__<model>__<dims>__<index fingerprint>` (for example
`assist__openai_text_embedding_3_small__1536__<12 hex>`), and searches go through an alias, so a
changed embedding model or chunking lands in a new collection and never mixes vectors.

Offline, Qdrant runs inside the process. In memory, the index disappears when the command ends,
so `de-assist --qdrant-path DIR ...` keeps it on disk (Qdrant local mode) and later commands find
it. Only one process may open a local-mode folder at a time.

### 3.6 Check it

```console
$ de-assist health
status          ok
version         0.1.0
profile         offline
config_hash     9d63c06e2f5bdc0a82e896971d7e7a0a86c9060636031eb6f34654ac96b2c729
llm             provider=fake model=evidence-echo configured=True
embedding       provider=fake model=hash-bow-256 configured=True
qdrant          status=ok location=path
index           collection=assist__hash_bow_256__256__1d914c0276f5 physical=assist__hash_bow_256__256__1d914c0276f5__g20261222151425327102 exists=True chunks=602 documents=49 last_indexed_at=2026-12-22T15:14:25+00:00
planner         rules
read_db         ok
store           ok
```

`configured=False` means the key the provider needs is not set; `store not migrated` means the
`assist` schema is missing (run `engine db upgrade`). Exit 0 when every part answers, 4 otherwise.

### 3.7 Try it end to end, offline

```bash
make inspect-demo        # once: the Inspector demo database, built by the real engine
make assist-demo         # index, ask, raw numbers, scheduled recipes, list the analyses
```

`assist-demo` runs every command with `ASSIST_PROFILE=offline`, the demo database for
`INSPECT_DSN` and `ASSIST_DSN`, and `--qdrant-path ~/.cache/de_assist/qdrant-offline`
(override with `make assist-demo ASSIST_QDRANT_PATH=...` or `INSPECT_DEMO_DSN=...`).

---

## 4. Indexing the docs

The corpus is set by `corpus.include` in `configs/assist.yaml`; the first group whose glob
matches a file decides its kind:

| `source_kind` | Globs |
|---|---|
| `runbook` | `docs/e1/runbooks/**/*.md` |
| `guide` | `docs/guide/**/*.md`, `README.md` |
| `contract` | `contracts/**/*.yaml`, `specs/**/contract.yaml` |
| `dag` | `airflow/config/dags/*.yaml` |
| `spec` | `specs/**/*.yaml`, `specs/**/*.md`, `docs/**/SPEC*.md`, `docs/e1/**/*.md` |

Images, hidden folders, `node_modules`, `_build` and files over 1 MB are left out. Markdown is
split by heading, paragraph, table (rows split with the header repeated) and code fence, with the
heading trail as the section ("Operations manual › 7. Retries and resume"); YAML by top-level key
and list item.

```console
$ de-assist index --dry-run
49 files would be indexed into assist__hash_bow_256__256__1d914c0276f5 (contract 9, dag 6, guide 20, runbook 2, spec 12)
  guide    README.md
  dag      airflow/config/dags/e1_berka_daily.yaml
  ...
$ de-assist index
assist__hash_bow_256__256__1d914c0276f5: 49 indexed, 0 unchanged, 0 removed, 0 failed; 602 chunks written
  indexed   README.md (7 chunks)
  indexed   airflow/config/dags/e1_berka_daily.yaml (2 chunks)
  ...
commit c45fa7995354...
$ de-assist index
assist__hash_bow_256__256__1d914c0276f5: 0 indexed, 49 unchanged, 0 removed, 0 failed; 0 chunks written
```

- A file whose content hash is already the active version is **unchanged**: nothing is embedded.
- A changed file is written as a new version, inactive, counted, then activated while its old
  version is deactivated in the same request. A failure leaves the old version serving.
- A full run (no paths) also **removes** (deactivates) documents whose file left the corpus.
- `de-assist index docs/guide/troubleshooting.md docs/e1/` indexes only those files or folders.
- `--rebuild` writes every file into a new physical collection and moves the alias only when all
  of them succeeded; a failure leaves the old collection serving.
- Every chunk carries `commit_sha` (`git rev-parse HEAD`, when git is there) and `indexed_at`.

Reindex after the docs change: `make assist-index` (`de-assist index`) is cheap when little
changed, and the default profile's embeddings are cached on disk, so even `--rebuild` pays only
for new text. Exit 4 when a file failed (the others are indexed).

---

## 5. Asking questions

```console
$ de-assist ask "How reliable was P1 in the last 9 days?"
status          answered
question        How reliable was P1 in the last 9 days?
asked as of     now
analysed at     2026-12-22T15:14:32.844053+00:00
data as of      2026-12-22T14:02:17.694905+00:00 .. 2026-12-22T14:02:17.694905+00:00
business as of  2021-05-25T00:00:00+00:00

Answer
  ...the answer, with [D1] style labels...

Sources (10)
  [D1] query run_list  days=9 limit=500 since=2026-12-13T15:14:32.890858+00:00 until=2026-12-22T15:14:32.890858+00:00 pipeline_id=e1_p1_core_banking
       11 rows · analysed 2026-12-22T15:14:32.890858+00:00 · data as of 2026-12-22T14:02:17.694905+00:00 · business as of 2021-05-25T00:00:00+00:00
       runs 11, 10, 9, 8, 7, 6, 5, 4 (+3 more)
  [M1] mart run_reliability_daily  days=9 pipeline_id=e1_p1_core_banking
       recipe run 1 · 7 rows · analysed 2026-12-22T15:14:32.899082+00:00 · data as of 2026-12-22T14:02:17.694905+00:00 · business as of 2021-05-25T00:00:00+00:00
       runs 1, 2, 3, 4, 5, 6, 7, 8 (+3 more)
  [S1] doc docs/assist/SPEC.md  section: Assist: ask the pipelines, with timestamped answers › 1. What it does
       version abe766088b23 · commit c45fa7995354 · indexed 2026-12-22T15:14:25+00:00
  ...

analysis        271480f6-464a-4ece-b86f-1bf181fd1b69
conversation    f8071dc3-c37c-4def-93e7-801ea68b052f
model           evidence-echo · 149 ms · tokens 4347/77 · $0.000000
```

Each D source shows the params as run, including the window it actually read (`since`, `until`),
so the analysis says exactly which rows it saw. Each M source names its `recipe run`. With
`--json` the command prints the whole stored analysis (the same object `POST /ask` returns,
trace included).

**Status** of the answer:

| Status | Meaning | Exit |
|---|---|---|
| `answered` | Every claim is cited and every figure was found in its evidence | 0 |
| `partial` | The model answered only part of the question from the evidence it had | 0 |
| `no_answer` | No evidence qualified (no model call), or no claim kept a valid citation | 0 |
| `flagged` | A claim prints a figure its cited evidence does not hold; the claim is kept and marked (section 14) | 0 |
| `error` | A node failed and no answer could be made; `error` says why | 4 |

A finished command exits 0 whatever the answer says: read the status. Only an `error` analysis
(and configuration or connection failures, section 12) exits 4.

**What to ask.** Name the pipeline (`P1`, `P5` or an id such as `e1_p2_cfpb`) and a window
("last 14 days", "this week", "this month", "today"); without one, ctl queries read the last 7
days. Topics the rule planner knows, and what each brings:

| Words in the question | Raw rows (D) | Mart (M) |
|---|---|---|
| fail, error, broke | `failed_steps` | |
| reliable, success, runs, uptime | `run_list` | `run_reliability_daily` |
| duration, slow, took, steps, p95 | `step_durations` | `step_duration_profile` |
| quarantine, rules, rejected, invalid | `quarantine_by_rule` | `quarantine_trend` |
| fresh, stale, late, lag, watermark, SLA | `freshness` | `freshness_sla` |
| reconcile, mismatch | `reconciliation` | `reconciliation_health` |
| breach, anomaly, observation, volumes | `observation_breaches` | |
| balances, accounts | `account_month` | `account_balance_trend` |
| complaints, CFPB | `complaint_month` | `complaint_trend` |
| banks, FDIC, assets, deposits, quarters | `bank_quarter` | `bank_quarter_movers` |
| mortgages, DLD, property | `dubai_mortgage_month` | |
| matching, golden, counterparty, precision | `match_metrics` | |
| status, overview, health, pipelines | `pipelines_status` | |
| how, why, explain, runbook, fix, configure | doc search | |

The LLM planner (default profile) reads the whole catalog with its descriptions and picks from it
freely; the table is still a good guide to what evidence exists.

**Follow-ups.** Every ask without `--conversation` starts a conversation; pass its id to continue
it (`de-assist ask "and P5?" --conversation f8071dc3-...`). The default profile rewrites a
follow-up into a standalone question first (`standalone` line in the output).

**Recipe runs.** By default the workflow may run a recipe whose stored result does not fit
(`analytics.allow_recipe_runs: true`; it is reused when its inputs have not changed).
`--no-recipe-runs` cites only a stored result for the same params; with none, the step is
skipped and listed under "Notes".

---

## 6. Asking about the past

```console
$ de-assist ask "What failed on P1?" --as-of 2026-12-19
status          answered
question        What failed on P1?
asked as of     2026-12-19T23:59:59.999999+00:00
analysed at     2026-12-22T15:15:10.395813+00:00
data as of      2026-12-18T08:01:55.283857+00:00 .. 2026-12-18T08:01:55.283857+00:00
```

`--as-of` takes a timestamp (no zone means UTC; `2026-12-19T13:00:00+04:00` works) or a date,
which means the **end** of that UTC day: "as of 19 Dec" includes everything written that day.
Every query and recipe step then reads history up to that time: runs that started later, and gold
rows written later, are hidden; the default window ends at `as_of`.

What `as_of` cannot do: `ctl.run`, `ctl.watermark`, quarantine `status` and gold rows are updated
in place, so it hides later rows but cannot bring back older values. A run still going at
`as_of` shows its final status; a watermark that moved later shows `null`; a gold row rewritten
later is hidden. Each query's description says this for its rows.

Two other ways to see the past:

- **Open the analysis made then** (`de-assist analyses list --until 2026-12-18`, then
  `analyses show ID`): its stored rows are exactly what it read, with their time stamps. This is
  the answer to "what did we know on 18 Dec?".
- **Re-run and compare** (the Analysis page, or `POST /analyses/{id}/rerun` and
  `GET /analyses/{id}/compare/{rerun}`): the same plan replayed now, then a per-source diff of
  `data_as_of`, row counts and changed cells.

---

## 7. Raw numbers and marts

Both are available without a model and without the workflow.

**Raw numbers (D)**: the named queries, run read-only, rows exactly as the database has them
(PII masked):

```console
$ de-assist queries run run_summary --param days=30
run_summary: 4 rows
params          days=30 limit=500 since=2026-11-22T15:14:40.470124+00:00 until=2026-12-22T15:14:40.470124+00:00
analysed_at     2026-12-22T15:14:40.470124+00:00
data_as_of      2026-12-22T14:02:17.694905+00:00
business_as_of  2021-05-25T00:00:00+00:00
run_ids         14, 13, 12, 11, 10, 9, 8, 7 (+6 more)

pipeline_id        | status    | runs | rows_read | rows_written | rows_quarantined | total_duration_s | ...
-------------------+-----------+------+-----------+--------------+------------------+------------------+
e1_p1_core_banking | failed    | 1    | 0         | 0            | 0                | 0.031            | ...
e1_p1_core_banking | succeeded | 9    | 898       | 3088         | 6                | 77791.08         | ...
e1_p2_fdic         | succeeded | 3    | 6         | 9            | 0                | 0.053            | ...
```

Common params (all optional): `pipeline_id`, `entity`, `since`, `until`, `days` (default 7; the
window is `[until - days, until]` when `since` is not given), `as_of`, `status`, `limit`
(default 500, at most 50000). Query-specific ones are in `de-assist queries list --json`
(`params_schema`). A value given with `--param` is JSON when it parses (`30`, `true`, `null`,
`"P1"`), else text (`2026-12-18`, `e1_p1_core_banking`). Gold queries filter business time (month,
quarter) only through `since` / `until`. A query whose table is not deployed returns no rows and
`not deployed: <table>`; that is not an error. More rows than `limit`: the result says
`truncated`.

**Marts (M)**: a recipe reads named queries as inputs and computes in Python (no I/O, no clock):
rates, p50/p95, day-on-day and month-on-month changes, rolling averages, ranks. Its rows are
appended to `analytics.<recipe>` with the standard columns `recipe_run_id`, `analysed_at`,
`data_as_of`, `business_as_of`, `recipe_version`, `params_hash`; nothing is ever overwritten, so
history by `analysed_at` is free and "latest" is a query.

| Recipe | Key | What it computes | Schedule |
|---|---|---|---|
| `run_reliability_daily` | pipeline_id, day | runs, succeeded, failed, skipped, success_rate, p50/p95 duration, rows written and quarantined | daily |
| `step_duration_profile` | pipeline_id, step | runs, p50, p95, max, share of the run | daily |
| `quarantine_trend` | pipeline_id, entity, rule, day | rows, change vs previous day, share of the entity | daily |
| `freshness_sla` | pipeline_id, entity | last success, lag hours, SLA hours (26; FDIC 170), breached | daily |
| `reconciliation_health` | pipeline_id, entity | runs checked, mismatches, mismatch rate, last mismatch run | daily |
| `account_balance_trend` | month_start | accounts, closing balance AED, month-on-month change, credits, debits | daily |
| `complaint_trend` | product, month_start | complaints, timely %, month-on-month change, rolling 3-month average | daily |
| `bank_quarter_movers` | quarter, cert | assets AED, quarter-on-quarter change, rank by change | weekly |

Percentages are 0–100 with 2 decimals, durations in seconds with 1, money in AED with 2, rounded
half-up in the recipe, so the figure an answer cites is the stored one. A ratio without a
denominator, or a change without a previous period, is empty.

**When to use which**: raw rows answer "what exactly happened" and let you check a figure to the
row; marts answer "how is it going" with the arithmetic done once, in tested code, and kept with
its time stamps. An answer usually cites both: the mart for the rate, the raw rows behind it.

---

## 8. Recipes and schedules

```console
$ de-assist recipe run run_reliability_daily --param days=30
run_reliability_daily v1: recipe run 2 (computed), 9 rows in analytics.run_reliability_daily
params          days=30
analysed_at     2026-12-22T15:14:42.935990+00:00
data_as_of      2026-12-22T14:02:17.694905+00:00
business_as_of  2021-05-25T00:00:00+00:00
run_ids         1, 2, 3, 4, 5, 6, 7, 8 (+6 more)

pipeline_id        | day        | runs | succeeded | failed | skipped | success_rate | p50_duration_s | ...
-------------------+------------+------+-----------+--------+---------+--------------+----------------+
e1_p1_core_banking | 2026-12-18 | 1    | 0         | 1      | 0       | 0.0          | -              | ...
e1_p1_core_banking | 2026-12-21 | 4    | 4         | 0      | 0       | 100.0        | 3.9            | ...
$ de-assist recipe run run_reliability_daily --param days=30
run_reliability_daily v1: recipe run 2 (reused, inputs unchanged), 9 rows in analytics.run_reliability_daily
```

**Reuse.** A run's fingerprint is the sha256 of the recipe name and version, its params, and for
each input the `data_as_of`, the SQL hash and a hash of its rows. A succeeded run with the same
fingerprint is returned as is ("reused"): no new run and no mart rows, but the reused run records
the check (`last_checked_at`, the time the inputs were found unchanged, and `reuse_count` + 1).
`--no-reuse` computes and writes a new run anyway. Each run is an `assist.recipe_run` row
(status `running`, `succeeded` or `failed`, `triggered_by` one of `cli`, `airflow`, `ui`, `api`,
`agent`, its inputs with their time stamps and hashes, `rows_written`, `error`,
`last_checked_at`, `reuse_count`).

**Scheduled.** `de-assist recipe run --scheduled` runs, with default params, every recipe whose
schedule is due: a `daily` recipe with no succeeded run (default params) in the last 20 hours, a
`weekly` one in the last 6.5 days. The time counts from the later of the run's start and its
last check, so a recipe reused on unchanged data is not due again until its period has passed
since that check. A failing recipe does not stop the others.

```console
$ de-assist recipe run --scheduled
recipe                | outcome | recipe_run_id | error
----------------------+---------+---------------+------
account_balance_trend | ran     | 3             | -
bank_quarter_movers   | ran     | 4             | -
complaint_trend       | ran     | 5             | -
freshness_sla         | ran     | 6             | -
quarantine_trend      | ran     | 7             | -
reconciliation_health | ran     | 8             | -
run_reliability_daily | not_due | 2             | -
step_duration_profile | ran     | 9             | -
```

Outcomes: `ran`, `reused`, `not_due` (the id is the last succeeded run) or `failed` (exit 4).
`--triggered-by airflow|cli` (default `cli`) is recorded on the runs.

**Airflow.** `airflow/config/dags/e1_analytics_daily.yaml` runs the same thing daily at 09:00
Asia/Dubai, after the P1 chain (Berka replay 01:00, then `e1_gold_daily`) and the P2 daily loads
(CFPB 06:00, DLD 07:00). Its first task calls `de_assist.cli.scheduled_recipes(triggered_by="airflow")`,
which returns 0, or 4 when a recipe failed: the task retries (3 times, doubling from 2 minutes),
and since the recipes that succeeded are no longer due, a retry runs only the failed ones. When
it succeeded, the second task, `prune_recipe_runs`, deletes old runs (below).
Failures alert through `E1_ALERT_WEBHOOK`; a run not done 3 hours after it was queued alerts too.
It runs at a fixed time rather than on the loads' assets so that a failed load still reaches the
reliability marts the same day. The Airflow image holds `de_assist` (the recipes need only the
base dependencies); in compose the tasks read the `postgres` service and write it as
`assist_writer`, the role `airflow-init` creates (operations manual 19.1).

**Pruning.** Marts are append-only, so old runs pile up. `de-assist recipes prune` removes recipe
runs that started more than `--older-than-days` (default 90) days ago, that no stored analysis
cites, and that are not the newest succeeded run of their recipe and params; failed runs that
old go too. Their mart rows go with them. Without `--execute` it is a dry run that reports what
it would delete per recipe:

```console
$ de-assist recipes prune --older-than-days 90
runs started before 2026-09-24T09:10:16.808945+00:00: would delete (dry run, add --execute) 2 recipe runs, 9 mart rows

recipe                | runs | failed | mart_rows
----------------------+------+--------+----------
run_reliability_daily | 2    | 1      | 9
$ de-assist recipes prune --older-than-days 90 --execute
runs started before 2026-09-24T09:10:17.404549+00:00: deleted 2 recipe runs, 9 mart rows
...
```

A run an analysis cites always stays: the analysis names the run its M rows came from.

---

## 9. Stored analyses

```console
$ de-assist analyses list --since 2026-12-01
analysis_id                          | analysed_at                      | status   | as_of | sources | question
-------------------------------------+----------------------------------+----------+-------+---------+----------------------------------------
271480f6-464a-4ece-b86f-1bf181fd1b69 | 2026-12-22T15:14:32.844053+00:00 | answered | now   | 10      | How reliable was P1 in the last 9 days?
1 of 1 (page 1)
$ de-assist analyses show 271480f6-464a-4ece-b86f-1bf181fd1b69
```

Filters: `--since` / `--until` on `analysed_at` (a date covers the whole UTC day; a timestamp is
inclusive), `--status`, `--run-id` (analyses citing that `ctl.run`), `--pipeline` (sources read
for that pipeline id, or a question naming it or its alias), `--search` (text in the question),
`--page`, `--page-size` (at most 200). `analyses show ID` prints the analysis like `ask` does;
`--json` adds the full trace: the plan and what the planner dropped, every retrieval stage (dense,
sparse, fused rankings), the rendered prompt and its sha256, the raw model output, the citation
and figure checks, tokens, cost and the time per node.

The tables are plain Postgres, so SQL works too:

```sql
SELECT analysis_id, analysed_at, status, question, data_as_of_min, data_as_of_max, cost_usd
FROM assist.analysis
WHERE analysed_at >= now() - interval '7 days'
ORDER BY analysed_at DESC;

SELECT label, kind, name, row_count, analysed_at, data_as_of, business_as_of, run_ids
FROM assist.analysis_source
WHERE analysis_id = '271480f6-464a-4ece-b86f-1bf181fd1b69'
ORDER BY label;
```

---

## 10. The pages

With `ASSIST_ENABLED=true` the Inspector app shows a nav group **Assist** (the app is served at
`/inspect/`; routes are hash routes, `/inspect/#/ask`). The pages call `/api/v1/assist` and send
`X-Assist-Caller: ui`, so recipe runs they start are recorded as `ui`. The design is
[SPEC section 11](../assist/SPEC.md#11-inspector-pages-assist-07).

| Page | Route | What it is for |
|---|---|---|
| Ask | `/ask` | A question box with an "as of" picker and an "allow recipe runs" toggle. The answer shows `[D1]` chips; each source is a card: D and M rows as a small table (with a line or bar chart when the rows have a date or month column), S as a quoted passage with a link to the file. Every card shows `analysed_at`, `data_as_of`, `business_as_of` and links to its runs. A follow-up continues the conversation. With model-written SQL on, an "allow model-written SQL" toggle too, and its D cards carry the **Model-written SQL** badge with the SQL ([section 16](#16-model-written-sql)) |
| Analyses | `/analyses` | Every stored analysis, newest first, filtered by text, status, pipeline, run and date range; a row opens its report |
| Analysis | `/analyses/:id` | One analysis: answer, sources, the plan, the checks (each figure and where it was found), the trace stages and usage. **Re-run** asks the same plan again now; **Compare** opens the diff with a re-run |
| Compare analyses | `/analyses/:id/compare/:other` | Two analyses side by side: answer and status changes, each source matched by kind, name and params (without the moving window), its as-of then and now, and added, removed and changed rows with the changed cells highlighted |
| Analytics | `/analytics` | The recipe catalog with each recipe's last run, schedule and freshness (counted from the run or its last check, as the schedule does: `fresh · checked 2.0 h ago` when a later call reused it) |
| Recipe | `/analytics/:recipe` | A params form and **Run** button, the run history (with how often each run was reused and when its inputs were last checked), and the mart rows of the chosen run (pick by `analysed_at`) with a chart |
| Raw numbers | `/analytics/queries` | The named query catalog: pick a query, fill its params, run it for the unprocessed rows and their as-of stamps (no planner, no model). With model-written SQL on, a **Write SQL** tab (`?tab=sql`): question, Generate, edit, Run |
| Run report panel | `/runs/:run_id` | "Analyses citing this run": every analysis whose sources include the run (`GET /analyses?run_id=`) |

![Ask page: the answer with its labelled sources, each with analysed_at, data_as_of and business_as_of](images/assist_ask.png)

![Analyses page: stored analyses with their time stamps and filters](images/assist_analyses.png)

![Analysis page: answer, sources, plan, checks and trace of one stored analysis](images/assist_analysis.png)

![Compare page: an analysis and its re-run, source by source, with changed cells](images/assist_compare.png)

![Analytics page: the recipe catalog with last run, schedule and freshness](images/assist_analytics.png)

![Recipe page: params form, run history and the mart rows of the chosen run](images/assist_recipe.png)

![Raw numbers page: one named query run with its rows and as-of stamps](images/assist_queries.png)

When assist could not start (a missing key, Qdrant down), the rest of the Inspector keeps working
and the assist pages show the 503 `UNAVAILABLE` message with its reason.

S passages link to the file at the commit it was indexed from, on
`https://github.com/Sha-Hifzan-Razzakh/data-engineering`. A fork or a mirror sets its own at
build time: `VITE_REPO_URL=https://git.example/org/repo npm run build`, or
`--build-arg VITE_REPO_URL=...` for `inspector/Dockerfile`.

---

## 11. In Docker

```bash
make assist-up
# same as:
docker compose -f docker-compose.yml -f docker-compose.inspector.yml -f docker-compose.assist.yml up -d --build qdrant inspector
# then, once, and after the docs change:
docker compose -f docker-compose.yml -f docker-compose.inspector.yml -f docker-compose.assist.yml exec inspector de-assist index
```

`docker-compose.assist.yml` adds:

- **`qdrant`** (`qdrant/qdrant:v1.21.0`, port 6333, volume `qdrantdata`);
- to **`inspector`**: the build arg `EXTRAS=api,assist` (image `e1-inspector:assist`),
  `ASSIST_ENABLED=true`, `ASSIST_DSN` (default: the compose `postgres` service),
  `ASSIST_PROFILE` (default `default`), `QDRANT_URL=http://qdrant:6333`, `QDRANT_API_KEY`,
  `OPENROUTER_API_KEY` and `OPENAI_API_KEY` from `.env`, and a volume for the embedding cache.

The Inspector image (`inspector/Dockerfile`) always copies `de_assist`, `configs/assist.yaml`
(`ASSIST_CONFIG=/opt/repo/configs/assist.yaml`), `docs/`, `contracts/`, `specs/` and the DAG
configs, so `de-assist index` inside the container finds the corpus; only the `assist` extra
decides whether Assist is installed. The default `make inspect-up` image is unchanged in
behaviour. There is no git in the image, so chunks indexed there have no `commit_sha`.

---

## 12. CLI reference

`de-assist [--profile default|offline] [--config FILE] [--qdrant-path DIR] COMMAND ...`

| Command | Does |
|---|---|
| `de-assist index [PATHS]... [--rebuild] [--dry-run] [--json]` | Index the corpus (or the given files and folders) into Qdrant; unchanged files skipped |
| `de-assist ask "QUESTION" [--as-of T] [--no-recipe-runs] [--conversation ID] [--sql/--no-sql] [--json]` | One analysis, stored and printed; `--sql` / `--no-sql` allows or forbids model-written SQL (default: on when `ASSIST_FREE_SQL`) |
| `de-assist queries list [--json]` | The query catalog: name, grain, tables read, columns (`--json` adds params schemas) |
| `de-assist queries run NAME [--param k=v]... [--json]` | One query's raw rows with their as-of |
| `de-assist recipes list [--json]` | The recipe catalog: version, schedule, mart, inputs |
| `de-assist recipe run NAME [--param k=v]... [--no-reuse] [--json]` | Run or reuse one recipe; prints the mart rows of that run |
| `de-assist recipe run --scheduled [--triggered-by airflow\|cli] [--json]` | Every due scheduled recipe, default params |
| `de-assist recipes prune [--older-than-days N] [--execute] [--json]` | Old recipe runs no analysis cites and that are not the latest result (default 90 days); a dry run unless `--execute` |
| `de-assist db grant-writer [--role NAME] [--password-env VAR] [--execute] [--dsn DSN] [--owner ROLE]` | Print, or apply as the database owner, the grants that let a role write `assist` and `analytics` only (creates the role when missing) |
| `de-assist analyses list [--since T] [--until T] [--status S] [--run-id N] [--pipeline ID] [--search TEXT] [--page N] [--page-size N] [--json]` | Stored analyses, newest first |
| `de-assist analyses show ID [--json]` | One analysis (`--json`: with its trace) |
| `de-assist health [--json]` | Config, keys, Qdrant and the index, the read database, the store, model-written SQL on or off |
| `de-assist sql schema [--refresh] [--json]` | What model-written SQL may read: the schema context the SQL model sees ([section 16](#16-model-written-sql)) |
| `de-assist sql ask "QUESTION" [--as-of T] [--run/--no-run] [--json]` | Ask the SQL model for a query, check it, run it (one repair); nothing is stored |
| `de-assist sql run "SELECT ..." [--as-of T] [--json]` | Check and run SQL with the same guards (exit 64 when rejected or refused by the database) |
| `de-assist sql eval [--golden PATH] [--canned] [--only ID]... [--min-accuracy PCT] [--json]` | Accuracy of the SQL model over the golden set on the demo database |
| `de-assist version` | The `de_assist` version |

`--param` / `-p` repeats; a key given twice is a usage error. `--json` output is never cut;
human tables cut long cells (`…`) and show a missing value as `-`.

**Exit statuses** follow the repo's conventions ([CLI reference](cli-reference.md#exit-codes)):

| Exit | When |
|---|---|
| 0 | Done. Includes an answer that is `partial`, `no_answer` or `flagged`: the status says what to read |
| 4 | Failure: an `error` analysis, a failed recipe (single or scheduled), a file that failed to index, `health` not `ok`, a configuration error (`configuration error: ...`, for example a missing `OPENAI_API_KEY` on the default profile or a bad `ASSIST_PROFILE`), or anything unexpected (`error: OperationalError: ...`; `DE_DEBUG=1` prints the traceback) |
| 64 | Usage error: a bad option or `--param`, an unknown query, recipe, analysis or conversation id, params a query or recipe refuses, no `INSPECT_DSN` / `ASSIST_DSN` |

There is no exit 1 for a failed answer: in this repo 1 means "succeeded with quarantined rows",
so a failure is 4, as for every other command. Piping into a reader that stops early
(`de-assist queries list | head`) ends quietly with 0.

**Make targets**:

| Target | Runs |
|---|---|
| `assist-install` | `pip install -e ".[dev,api,assist]"` |
| `assist-index` | `de-assist index` (profile, Qdrant and keys from the environment) |
| `assist-up` | The compose overlay: `qdrant` and the Inspector with assist enabled |
| `assist-demo` | Offline on the demo database: `index`, `ask`, `queries run`, `recipe run --scheduled`, `analyses list` |

---

## 13. API reference

Mounted at `/api/v1/assist` by `de-inspect serve` when `ASSIST_ENABLED=true` and the extra is
installed. Same `X-API-Key` rule and error envelope as `/api/v1/inspect`:
`{"error": {"code", "message"}}`.

| Method | Path | Body / query | Returns |
|---|---|---|---|
| GET | `/health` | | Always 200: `status` (`ok`, `degraded`, `unavailable`), profile, models, planner, `config_hash`, Qdrant, index (collection, chunks, documents, last indexed), store |
| POST | `/ask` | `{question (1–2000 chars), conversation_id?, as_of?, allow_recipe_runs?, allow_sql?}` | The stored analysis: sources inline, trace (`allow_sql: true` while model-written SQL is off: 400) |
| GET | `/analyses` | `q, status, pipeline_id, run_id, from, to, page, page_size` | `{items, total, page, page_size}` |
| GET | `/analyses/{id}` | | The analysis with sources, trace and its re-runs |
| POST | `/analyses/{id}/rerun` | | A new analysis with `rerun_of` set: the stored plan replayed now |
| GET | `/analyses/{id}/compare/{other}` | | Per-source diff: as-of then and now, row counts, added / removed / changed rows |
| GET | `/conversations/{id}` | | Messages with their analysis ids |
| GET | `/queries` | | The query catalog with params JSON schemas |
| POST | `/queries/{name}/run` | `{params}` (optional) | Raw rows with `as_of`, `sql_sha256`, `missing_sources` (no model) |
| GET | `/recipes` | | The recipe catalog with each one's latest run |
| POST | `/recipes/{name}/run` | `{params, reuse}` (optional) | The mart rows of the run (`triggered_by` `ui` with `X-Assist-Caller: ui`, else `api`) |
| GET | `/recipes/{name}/runs` | `page, page_size` | Runs of one recipe, newest first |
| GET | `/marts/{recipe}` | `recipe_run_id` (default: the newest succeeded run), `page, page_size` | Mart rows of one run, with the run |
| GET | `/sql/schema` | `refresh` | What model-written SQL may read: tables, columns, PII flags, keys, joins, the prompt text (404 while it is off) |
| POST | `/sql/generate` | `{question, as_of?}` | `{sql, explanation, valid, problems, tables, attempts, model, prompt_version}`: written and checked, not run |
| POST | `/sql/run` | `{sql, question?, as_of?}` | A `QueryResult` (`name: "free_sql"`, `generated_sql`), through the same checks; a rejection or a database error is 400 |

`/health` has `sql: {enabled, model?, prompt_version?, limit?, allow?}`.

Errors: `BAD_REQUEST` 400, `UNAUTHORIZED` 401, `NOT_FOUND` 404 (unknown analysis, conversation,
query, recipe or recipe run), `RECIPE_FAILED` 500, `DB_UNAVAILABLE` 503, `UNAVAILABLE` 503 (assist
could not start; the message says why). `from` / `to` take a date (the whole UTC day) or a
timestamp; `page_size` is at most 200. Example:

```bash
curl -s -X POST -H "Content-Type: application/json" -H "X-API-Key: $INSPECT_API_KEY" \
  -d '{"question": "How reliable was P1 this week?", "as_of": "2026-12-19T23:59:59Z"}' \
  http://127.0.0.1:8090/api/v1/assist/ask | jq '{status, analysis_id, sources: [.sources[] | {label, name, data_as_of}]}'
```

The interactive OpenAPI page at `/docs` lists every route and body.

---

## 14. How numbers are checked

1. **The evidence is the only input.** The model sees the question and the labelled evidence:
   for D and M items the name, params, `analysed_at`, `data_as_of`, `business_as_of` and at most
   50 rows (`answer.prompt_rows`); for S items the document, section and text. Rendering is
   deterministic, so the prompt's sha256 identifies it in the trace.
2. **Citations are validated** (from policy-intel): unknown labels are removed, a claim left
   without a source is dropped, and with no valid claim the answer is `no_answer`. The sources
   shown are built from the evidence, never from model text.
3. **Every figure is checked.** Each number a claim prints (integers, decimals, percentages,
   money; `1,234`, `%`, `AED`/`USD`, `K`/`M`/`bn` normalised; dates, times and ids like `P1` left
   out) must equal a cell in one of the claim's cited D or M rows, rounded to the figure's own
   precision (`91.7%` matches `91.67`), or appear in a cited S passage. Only rows shown to the
   model count; the item's params and row count count as cells. Figures in the answer text that no
   claim prints are checked against all used labels.
4. **A failed check is visible.** The claim is kept, marked `unsupported_figure:<n>`, and the
   answer becomes `flagged`; `ask` lists such claims under "Flagged claims", and the trace's
   figure check says for every figure where it was found (label, row, column) or in which uncited
   source it was found instead.
5. **Arithmetic is done by recipes**, in code, with fixed rounding, and the result is stored, so
   a rate in an answer is a stored cell, not a model's sum.

---

## 15. Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `error: set INSPECT_DSN (or E1BANK_DSN): ...` / `set ASSIST_DSN ...` (exit 64) | No database for reads or writes | Export the DSN (section 3.2) |
| `configuration error: provider 'openai' needs the environment variable OPENAI_API_KEY` (exit 4) | Default profile without its keys | Set `OPENAI_API_KEY` and `OPENROUTER_API_KEY`, or use `--profile offline` |
| `configuration error: ASSIST_PROFILE must be one of default, offline` | A typo in the environment | Fix `ASSIST_PROFILE` |
| `health`: `store not migrated`; `ask` fails with `relation "assist.analysis" does not exist` (or `column "last_checked_at" does not exist`) | Migrations 0005 to 0007 not applied | `engine db upgrade --dsn ...` |
| `permission denied for schema assist` / `for table analysis` | The `ASSIST_DSN` role lacks its GRANTs, or a table was created after them without default privileges | `de-assist db grant-writer --role ... --execute` as the owner ([operations manual 19.1](operations-manual.md#191-the-assist_dsn-role)) |
| `could not record the reuse of recipe run N` in the log | The role may not `UPDATE assist.recipe_run` | The reuse still answers; grant the writer role (row above), or the recipe stays due |
| `tiktoken unavailable (...): estimating tokens from words` | tiktoken could not download its encoding (no network) | Harmless: tried once per process. `ASSIST_TOKENIZER=words` skips it |
| Answers never cite an `S` source; `health` shows `exists=False` or `chunks=0` | The docs are not indexed in this Qdrant (offline in memory: the index ended with the last command) | `de-assist index`; offline, pass the same `--qdrant-path` to `index` and `ask` |
| `qdrant status=error ... All connection attempts failed` | Qdrant not running or `QDRANT_URL` wrong | Start it (section 3.5), check the URL |
| `Storage folder ... is already accessed by another instance of Qdrant client` | Two processes opened the same `--qdrant-path` | Run one at a time, or use a server |
| `Qdrant client version ... is incompatible with server version` warning | Server and client minor versions more than one apart | Use the image tag of the compose file and CI (`qdrant/qdrant:v1.21.0`) |
| `/api/v1/assist/...` answers 503 `UNAVAILABLE: assist could not start: ...` | The build failed at startup (a key, Qdrant, the DSN); the reason is in the message and the server log | Fix it and restart `de-inspect serve`; the rest of the Inspector keeps working |
| `/api/v1/assist` is 404 | `ASSIST_ENABLED` not true, or the extra is not installed (the server logs `ASSIST_ENABLED is set but de_assist cannot be imported`) | `ASSIST_ENABLED=true`; `make assist-install`, or the image with `EXTRAS=api,assist` |
| Status `no_answer` with `reason: no_evidence` | The planner found no step, or every query's tables are not deployed | Name the pipeline and a topic (section 5); check `de-assist queries run ...` |
| Status `flagged` | A claim printed a figure its evidence does not hold | Read the flagged claim; the evidence rows in the analysis are the numbers to trust |
| A recipe step is skipped: `recipe runs are off and no stored result has these params` | `--no-recipe-runs` (or `allow_recipe_runs: false`) and no stored run with the same params | Run it: `de-assist recipe run NAME --param ...`, or allow recipe runs |
| `<recipe>: inputs [...] were truncated at their row limit` (exit 4) | An input query had more than 50,000 rows | Narrow the recipe's params (`days`, `since`, `quarters`) |
| `recipe run --scheduled` shows `not_due` after a late load | The recipe already ran today (within 20 h) with default params | `de-assist recipe run NAME --no-reuse` refreshes it now |
| Old analyses cite S passages that are no longer in the docs | The file changed; old versions stay inactive in Qdrant and the passage text is stored with the analysis | Expected: the stored analysis is the record of what was read |

| `model-written SQL is off: ...` (exit 64, or 404 / 400 from the API) | `ASSIST_FREE_SQL` is not true | Set `ASSIST_FREE_SQL=true` and restart `de-inspect serve` (section 16) |
| A step is skipped: `model-written SQL rejected after 2 attempts: ...` | The model's query broke a rule twice (a table outside `sql.allow`, an unqualified name, a denied function, ...) | Read the reasons in the analysis' trace; rephrase, or add a named query for the question |
| A step error: `model-written SQL failed in the database after 2 attempts: ...` | The query failed twice (an unknown column, the statement timeout) | The SQL and each error are in the trace (Model-written SQL); `de-assist sql ask` shows the attempts |

More in [troubleshooting](troubleshooting.md) and the [known issues](known-issues.md#still-open-assist).

---

## 16. Model-written SQL

The named queries and recipes answer most questions. When none of them fits ("how many entities
does each pipeline load, by load type?"), Assist can write its own read-only SQL for the
question, run it with every guard the named queries have, and cite its rows as **D** evidence
marked **Model-written SQL**. It is off by default.

### 16.1 Turning it on

```bash
export ASSIST_FREE_SQL=true      # or sql.enabled: true in configs/assist.yaml
de-assist health                 # sql  on model=... prompt_version=sql.v1 limit=500
```

Restart `de-inspect serve` after changing it: `/health` then reports `sql.enabled: true`, the
Ask page shows **Allow model-written SQL**, and the Raw numbers page gets a **Write SQL** tab. The
SQL is written by `sql.llm` when set, else the planner model (on the offline profile a scripted
fake that knows a few demo questions). `ASSIST_FREE_SQL=false` turns it off whatever the config
says. Per question: `--sql` / `--no-sql` on `de-assist ask`, `allow_sql` on `POST /ask`, the
toggle on the Ask page.

Only the LLM planner chooses it (prompt `plan.v2`, which lists the `sql` step as a last
resort), and only when no named query or recipe fits: a plan that has both keeps the named ones
and drops the SQL step, and at most one SQL step runs per question. The rule planner (offline)
never plans it.

### 16.2 What it can read

`sql.allow` lists the tables, as `schema.table` or `schema.*`. The default:

```yaml
sql:
  allow: [gold.*, analytics.*, ctl.pipeline, ctl.pipeline_entity, ctl.run, ctl.step_log,
          ctl.watermark, ctl.reconciliation, ctl.observation, ctl.match_metrics]
```

Never `src`, `bronze`, `silver`, `quarantine`, `assist` or `gov` unless an entry names them, and
never the system catalogs (`pg_catalog`, `information_schema`, `pg_*`) whatever the list says.
Of those, the model sees only the tables that exist and the read role may `SELECT`
(`de-assist sql schema` prints exactly what it sees): columns and types, descriptions (from
`e1.catalog`, the recipe registry, the ctl texts in `de_assist/sql/schema.py`, `ctl.column_map`
and Postgres comments), PII flags, keys, join hints and row estimates. The read role should not
see `src`, `bronze` or `silver` at all ([operations manual 19.6](operations-manual.md#196-model-written-sql)).

### 16.3 How it is checked

1. **Written** with prompt `sql.v1`: the schema, the question, the current time and the as-of
   time; rules: allowed tables only, schema-qualified names, explicit columns, arithmetic in
   SQL, few rows, PII columns only when needed, gold and analytics before ctl for business
   questions. The reply is `{"sql", "explanation"}`; an empty `sql` means the tables cannot
   answer (the step is skipped).
2. **Validated** (`de_assist/sql/validate.py`, sqlglot): exactly one statement; only `SELECT` /
   `WITH` (`UNION` fine); no `INSERT` / `UPDATE` / `DELETE` / DDL / `COPY` / `SET` anywhere,
   CTEs included; no `SELECT INTO`, no `FOR UPDATE`; no denied function (`sql.deny_functions`:
   `pg_sleep`, file and large-object functions, `dblink`, `set_config`, locks, sequences, the XML
   helpers that run a query given as text, every `pg_*`); every table schema-qualified, allowed
   and existing. What runs is the statement rendered back from the checked tree (comments gone).
3. **Run** like a named query: `SELECT * FROM (<sql>) AS q LIMIT <limit + 1>` through the
   Inspector's read connection, in a read-only transaction with the same statement timeout;
   PII masked; values JSON-safe; stamped with `analysed_at` (now), `data_as_of` (the oldest
   last-written time over the tables read), `run_ids` (an output `run_id` column) and
   `business_as_of` (the latest `month_start` or `quarter` in the rows).
4. **Repaired once**: a rejection or a database error goes back to the model with the reason
   (`sql.max_attempts`: 2 tries in all). Still failing, the step is skipped (rejected) or
   recorded as a step error (database), and the answer goes on with the other evidence.
5. **Answered** with prompt `answer.v2`: the block is marked `generated="true"` with its SQL, and
   the model is told such rows are less certain and to say so. The figure check reads its rows
   like any D item's (never numbers in the SQL text).

A re-run replays the stored SQL (no model call), so the comparison reads the same query.

PII: an output column is masked when its lineage reaches a PII column of a table it read
(through CTEs and subqueries; a `count(...)` of PII values is not masked). When the lineage
cannot be traced, every output column named like a PII column of a table it read is masked.

### 16.4 Reading the badge

In the Ask and Analysis pages a D card of model-written SQL has the **Model-written SQL** badge,
an amber edge, the question it was written for, the note on how it was checked (tables, row
cap, masked columns) and the SQL in a collapsible block with **Copy**. Treat its figures as a
draft: check the SQL does what the question means (filters, time window, as-of). The Analysis
page's trace has every attempt with its problems and errors.

The **Write SQL** tab of Raw numbers does the same by hand: a question, **Generate** (write and
check), edit the SQL, **Run**, and the rows with their as-of. Nothing is stored.

```bash
de-assist sql ask "How many entities does each pipeline load, by load type?"
de-assist sql ask "..." --no-run --json      # the attempts, checked but not run
de-assist sql run "SELECT pipeline_id, count(*) AS runs FROM ctl.run GROUP BY 1"
de-assist sql schema | less
```

### 16.5 Measuring accuracy

`tests/assist/sql/golden.yaml` has 22 questions about the Inspector demo database (runs, steps,
quarantine counts, checks, gold aggregates), each with the expected rows and a canned query.
`de-assist sql eval` asks the configured SQL model each question, runs its query and compares
the rows: order does not matter, columns match by value (names, order and extra columns are
the model's choice), numbers to 2 decimals.

```bash
de-inspect demo --create --dsn postgresql://postgres@localhost:5432/e1_inspect_demo
export INSPECT_DSN=postgresql://postgres@localhost:5432/e1_inspect_demo ASSIST_FREE_SQL=true
de-assist sql eval                      # the real model: needs OPENROUTER_API_KEY
de-assist sql eval --only success_rate --json
de-assist sql eval --canned             # the canned SQL: checks validator, executor, comparison
de-assist sql eval --min-accuracy 80    # exit 4 below 80 %
```

It prints each item (ok, attempts, why it failed), the accuracy, the mean attempts and the
tokens and cost. CI runs the canned half offline; the model half needs a key, so the owner runs
it after changing the model or the `sql.v1` prompt.
