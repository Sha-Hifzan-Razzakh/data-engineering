# Known issues

These problems turned up while the guides were written: each writer ran the commands they
document on a local Postgres 16 and on the fixture data. Most were fixed in the "fix known issues"
change and Assist's in ASSIST-09; the table at the top says how. The rest are still open and listed below with where the code
is, so each can be a small PR.

Severity: **High** blocks a pipeline or gives wrong numbers. **Medium** confuses operators or
automation. **Low** is stale text or an unused setting.

## Contents
- [Fixed](#fixed)
- [Still open: configuration accepted but not used](#still-open-configuration-accepted-but-not-used)
- [Still open: coverage gaps](#still-open-coverage-gaps)
- [Still open: Assist](#still-open-assist)

## Fixed

| # | Was | Now |
|---|---|---|
| D1 | `python -m e1.catalog.export` failed on a real P1 database: NULL `_run_id` on the unknown (-1) and inferred dimension members, and NULL `birth_date` on `gold.dim_client`. | Dimension rows without a run are stamped with the run that refreshes them (`stamp_dimension_runs` in `e1/p1/gold_dims.py`), so `_run_id` stays NOT NULL. `dim_client.birth_date`, `birth_year`, `gender` and `fact_transaction.client_age_at_transaction` are declared nullable (they are empty for unknown and inferred members). Contracts `dim_client` and `fact_transaction` moved to 2.0.0. A database built before the fix exports after one more `engine gold dims` or `engine run`. |
| D2 | A run that ended with code 3 from validation resumed into the same bronze batch and returned 3 forever. | A validation breach is recorded as `params.breach = "validation"` and is not resumed: the next `engine run` says why and starts a fresh run. Code 3 from other steps (e.g. missing FX rates) still resumes. |
| D3 | `engine validate` run twice duplicated quarantine rows, including discarded ones. | Validation clears the run's open rows first and never re-inserts a row the run already has as resolved or discarded (matched on `_row_hash`). |
| D4 | `ctl.run.rows_quarantined` added up on every validation of the same run. | Recomputed from the quarantine tables. |
| D5 | `engine reprocess` crashed on the CFPB, FDIC and DLD quarantine tables (`UndefinedColumn quarantine_id`). | It refuses API-pipeline quarantine tables before opening a run, names the alternative (`engine pipeline entity ... --start --end`) and exits 64. |
| D6 | `ctl.run.status` differed by writer for the same code. | One mapping, `de_core.errors.run_status`: 0 and 1 → `succeeded`, 2 → `skipped`, 3 and 4 → `failed`, used by every writer (engine, API pipelines, reprocess, P1 gold/fx, P5, P3 silver). Older rows written as `succeeded` with code 2 stay as they were. |
| D7 | `streaming.ops.latency` and `streaming.ops.reconcile` crashed on a fresh database. | Both create their tables; `reconcile` exits 2 with "run the stream jobs first" when its ledger is empty. |
| D8 | The P3 concurrency guard printed "exiting with code 2" but exited 0. | It exits 2, so the later tasks don't run (the job run shows as failed; its retry checks the guard again). A skipped-not-failed run would need a notebook task value; see the comment in `spark/e1_p3/databricks.yml`. |
| E1–E4 | Exit 2 meant both "no new data" and "bad command"; return codes were passed through unevenly; crashes exited 1 or 2. | Usage errors exit 64. Every command that produces a return code exits with it. A config error exits 4 (and is recorded as 4 when a run was open). Any other crash prints one line and exits 4; `DE_DEBUG=1` shows the traceback. See [CLI reference](cli-reference.md). |
| E5 | Raw tracebacks from `pipeline gold` before `config apply`, `match review list` before the first match run, `drift-check` with a bad config. | Clear messages and defined exit codes. |
| E6 | `engine db upgrade` printed nothing. | It logs each revision it applies. |
| E7 | Some `python -m` tools ignored `--help` and ran (or crashed). | They print usage and exit 0; unknown options exit 64. |
| E8 | `engine db upgrade` failed with a `TypeError` on a SQL_ASCII database. | It refuses a non-UTF8 database with the `createdb -E UTF8` / `initdb -E UTF8` fix; the test cluster is created as UTF8. |
| V1–V2 | The Airflow image lacked `specs/` and `sql/`; containers got `E1BANK_DSN` with host `localhost`; the DLD landing folder wasn't mounted. | The image holds an editable install with `specs/`, `sql/`, `migrations/`; compose sets the DSN to `postgres:5432` (override with `AIRFLOW_E1BANK_DSN`) and mounts `data/landing/dld`; unused `AIRFLOW_CONN_*` lines removed. Checked by tests and the CI image job (not run here: no Docker). |
| V3–V5, V8 | Passwords and env vars disagreed between `.env.example`, the Makefile and the tools; the Inspector read `E1_DSN`; `make install` lacked the API extra. | One local password (`e1bank`); `.env.example` lists every variable the code reads (kept true by `tests/test_env_example.py`); the Inspector reads `INSPECT_DSN`, then `E1BANK_DSN` (`E1_DSN` is a deprecated alias); `make install` installs `.[dev,api]`. |
| V6 | `make types` failed with numpy 2.5. | mypy targets Python 3.12, as CI and the images do. |
| V7 | P6 `source_root` had no default; the P3 catalog defaulted to a catalog Terraform never creates. | `source_root` is documented as required (`--var` / `BUNDLE_VAR_source_root`); the P3 catalog has no default, so a target without one fails at deploy. Checked by `tests/test_bundles.py`. |
| C4 | The P1 `pipeline.yaml` named a missing build file. | Removed; every `build:`/`ddl:` path in the specs is now checked by a test. |
| G6 | `/complaints/summary` returned 501. | Implemented on `gold.fact_complaint` (503 with a clear message before P2 gold exists). |
| — | Stale "pending" docstrings, the P5 step messages as Python dict reprs, "silver runs 5..4" from `engine gold facts`. | Rewritten; P5 messages are JSON; `gold facts` says "no silver runs after N". |
| A4 | A reused recipe result wrote no run, so the recipe stayed due and every `--scheduled` call read its inputs again until the data moved. | Migration 0007 adds `assist.recipe_run.last_checked_at` and `reuse_count`: a reuse stamps the run it reused (its own short transaction; a failed stamp is logged and the reuse still answers). The schedule counts from the later of `started_at` and `last_checked_at`, so on unchanged data the next call is `not_due`. The API's run objects and the Inspector's freshness chip show both. |
| A5 | Marts were append-only and nothing pruned them. | `de-assist recipes prune [--older-than-days 90] [--execute]` (`marts.prune_runs`) deletes runs older than the cutoff that no analysis cites and that are not the newest succeeded run of their recipe and params (failed ones too); mart rows go by `ON DELETE CASCADE`. Dry run by default. `e1_analytics_daily` runs it daily after the recipes ([operations manual 19.3](operations-manual.md#193-the-recipe-schedule)). |
| A6 | In the Airflow compose the analytics task wrote with the database owner. | `de_assist/db/grants.py` holds the writer grants; `de-assist db grant-writer --role NAME [--password-env VAR] --execute` creates the role and applies them. `airflow-init` runs `engine db upgrade` and then that command, and the analytics tasks write as `assist_writer` (`ASSIST_WRITER_PASSWORD`, `AIRFLOW_ASSIST_DSN`). A test keeps the SQL in [operations manual 19.1](operations-manual.md#191-the-assist_dsn-role) equal to the code, and one checks on a database that the role writes `assist` and `analytics` but not `gold` or `ctl`. |
| A8 | Without network access tiktoken tried its download on every call before falling back to words. | One loader for the process (`de_assist.ingestion.tokens.cl100k_encoding`, used by chunking and usage estimates) tries once and remembers success or failure. `ASSIST_TOKENIZER=words` skips tiktoken entirely. |
| A10 | Piping `de-assist`, `de-inspect` or `engine` output into `head` ended with `error: BrokenPipeError` and exit 4. | `ReturnCodeGroup` points stdout at `/dev/null` and exits 0 when the reader closes the pipe. Help printed through rich (the default when rich is installed) still exits 1 quietly: that is rich's own handling. |

## Still open: configuration accepted but not used

| # | Issue | Where |
|---|---|---|
| C1 | `alerts:` in `pipeline.yaml` is validated but nothing acts on it; P1 lists an `email` hook that no code implements, and `ctl_run_failed` only logs. | `de_core/config/models.py`, `e1/orchestration/alerts.py` |
| C2 | `entities[].passthrough` and `entities[].quality_profile` are never read. The gold keys `kind`, `scd`, `natural_key`, `grain`, `unknown_member`, `inferred_members`, `partition`, `depends_on` are only validated or descriptive. | `de_core/config/*` |
| C3 | `load_type: cdc` is accepted, but the extractor treats it like `full`. | `de_core/extract/*` |
| C5 | `specs/E1-uae-bank/P5-counterparty-master/match/pipeline.yaml` is not pipeline v2, so `engine config validate` rejects it; its `schedule: after e1/gold/daily` isn't wired to any DAG. | P5 spec |
| C6 | The `sink` reconciliation layer is allowed by the check constraint but nothing writes it; `setup_logging` (JSON logs) is never called by the `engine` CLI. | `migrations/`, `de_core/observe/logging.py` |

## Still open: coverage gaps

| # | Gap |
|---|---|
| G1 | No DAG schedules P5 (GLEIF load, matching) or `engine reconcile-keys`. |
| G2 | Nothing writes `gov.contract_test_result`, `gov.cost_daily` or `gov.drift_check`. |
| G3 | P5 never sets `gold.bank_quarter.counterparty_sk` or `gold.fact_property_transaction.developer_sk`, though their DDL comments say "until P5". |
| G4 | The catalog, contracts, masks and backups cover only the 18 P1 tables. P2–P5 PII columns (CFPB complaint narrative, DLD broker phone and email) and `gold.agg_customer_segment` are not covered. |
| G5 | `cdc_to_silver` is missing from the consumer-lag jobs. |

## Still open: Assist

Found while building the CLI, the DAG and the CI job (ASSIST-08). See the
[Assist user guide](assist-user-guide.md).

| # | Issue | Where |
|---|---|---|
| A1 | The offline profile keeps Qdrant in memory, so an index made by one `de-assist` command is gone for the next: `de-assist ask` then finds no S evidence. Pass the same `--qdrant-path` to both (as `make assist-demo` does) or point the profile at a server. | `configs/assist.yaml` (`profiles.offline.qdrant`) |
| A2 | `as_of` hides rows written later but cannot restore values updated in place (`ctl.run` status, watermarks, quarantine status, gold rows). A run still going at `as_of` shows its final status. Use the analysis stored at the time for "what did we know then". | `de_assist/data/catalog.py` |
| A3 | `e1_analytics_daily` runs at 09:00 Dubai, not on the loads' assets (the factory's asset list means "all of them", so one failed load would stop the marts). A load that lands later reaches the daily marts the next day; scheduled recipes are not due again for 20 hours. | `airflow/config/dags/e1_analytics_daily.yaml`, `de_assist/analytics/runner.py` (`DUE_AFTER`) |
| A7 | Answers on the offline profile are mechanical: the evidence-echo model restates evidence and often cites an S passage instead of the numbers. The D and M sources, checks and time stamps are real; the text is not a real answer. | `de_assist/providers/llms.py` (`EvidenceEchoLLM`) |
| A9 | Chunks indexed inside the Inspector image carry no `commit_sha` (no git there); the doc version (file hash) still identifies the text. | `inspector/Dockerfile`, `de_assist/ingestion/indexer.py` (`git_head`) |
| A11 | The Qdrant image is pinned to the client's version (`qdrant/qdrant:v1.21.0`) in the compose overlay and the CI job; upgrading `qdrant-client` means bumping both, or the client warns about the version gap. | `docker-compose.assist.yml`, `.github/workflows/ci.yml` |
| A12 | Model-written SQL (off by default, `ASSIST_FREE_SQL`) is not guaranteed to be right: the validator makes it safe (read-only, allowed tables, masked), not correct. A query can read the wrong window, join wrongly or count the wrong thing, and the figure check only proves the answer copied its rows. The as-of time is applied by the model's own filter (the prompt asks for `started_at` / `_updated_at <=` the time), not by the executor; the stamps say what the tables held. PII is masked by lineage, and by column name when the lineage cannot be traced, so a renamed PII value in an untraceable query (two outputs with one name, a construct sqlglot cannot qualify) shows unmasked; a `count(...)` of PII values is never masked. `de-assist sql eval` measures accuracy on the demo; the badge tells readers. | `de_assist/sql/`, [user guide 16](assist-user-guide.md#16-model-written-sql) |
