# Known issues

These problems turned up while the guides were written: each writer ran the commands they
document on a local Postgres 16 and on the fixture data. None of them is fixed yet. Each entry
says what goes wrong, how to see it, and where the code is, so the fix can be a small PR. The
guides already warn about the ones that affect daily operation.

Severity: **High** blocks a pipeline or gives wrong numbers. **Medium** confuses operators or
automation. **Low** is stale text or an unused setting.

## Contents
- [Data and run state](#data-and-run-state)
- [Exit codes and error handling](#exit-codes-and-error-handling)
- [Deployment and environment](#deployment-and-environment)
- [Configuration accepted but not used](#configuration-accepted-but-not-used)
- [Coverage gaps](#coverage-gaps)
- [Stale text](#stale-text)

## Data and run state

| # | Severity | Issue | How to see it | Where |
|---|---|---|---|---|
| D1 | High | `python -m e1.catalog.export` fails on a real P1 database: `ArrowInvalid: Column '_run_id' is declared non-nullable but contains nulls`. The `-1` unknown members and inferred members carry NULL `_run_id` (and `birth_date` on `gold.dim_client`), while the catalog and data dictionary declare them NOT NULL. Blocks the P6 Parquet load path. | Run P1 on the fixture bank, then the export. | `e1/catalog/export.py`, `e1/p1/gold_dims.py`, `docs/e1/data_dictionary.md` |
| D2 | High | A run that ends with code 3 because of bad source rows resumes into the same bronze batch on every later `engine run`, so it returns 3 again (attempt 2, 3, …). Only `engine run --no-resume` gets past it. | Insert a row that breaks a quarantine rule, run twice. | `de_core/engine/run.py` (resume path) |
| D3 | High | Running `engine validate --run-id N` again appends that run's failing rows to quarantine again, including rows already discarded (2 bad rows became 6). `run_validation` never clears the run's earlier quarantine rows, unlike `run_silver` (`_clear_run_quarantine`). | `engine validate --run-id N` twice. | `de_core/validate/run.py` |
| D4 | Medium | `ctl.run.rows_quarantined` keeps adding on every validation of the same run (resumes, repeated validates), so it overstates the count (8 shown for 2 real rows). | Same as D2/D3. | `de_core/engine/run.py` (`log_result`) |
| D5 | Medium | `engine reprocess` fails on the API pipelines' quarantine tables (CFPB, FDIC, DLD) with `UndefinedColumn: column "quarantine_id" does not exist`, even when they are empty. Those tables have `_run_id`/`_ingested_at` and no `quarantine_id`/`failed_rules`. | `engine reprocess` on `e1_p2_cfpb`. | `de_core/validate/quarantine.py`, `de_core/pipeline/api_pipeline.py` |
| D6 | Medium | `ctl.run.status` differs by writer for the same return code: code 3 is `failed` for engine runs but `succeeded` for API pipelines, reprocess and P5; code 1 is `failed` for the P1 gold/fx commands. | Compare `ctl.run` rows after each command. | `de_core/engine/run.py`, `de_core/pipeline/api_pipeline.py`, `e1/p5/*` |
| D7 | Medium | `streaming.ops.latency` and `streaming.ops.reconcile` crash with `UndefinedTable` on a fresh database; they don't create the stream tables. | Run them before the stream jobs. | `streaming/ops/latency.py`, `streaming/ops/reconcile.py` |
| D8 | Medium | The P3 concurrency guard prints "exiting with code 2" but exits 0, so the later job tasks still run. | Start two silver runs. | `spark/e1_p3/src/03_silver_trades.py` |

## Exit codes and error handling

| # | Severity | Issue | Where |
|---|---|---|---|
| E1 | Medium | Exit code 2 means two things: "no new data / skipped" and every CLI usage error (missing DSN, `BadParameter`, replay errors). Automation can't tell them apart. | `de_core/cli.py` and Typer defaults |
| E2 | Medium | A `ConfigError` raised inside `engine run` is recorded in `ctl.run` as code 4, but the CLI exits 2. | `de_core/cli.py` (`run`) |
| E3 | Medium | Uncaught exceptions in `engine pipeline entity`, `match run`, `config apply` and `reprocess` exit 1, the same as "succeeded with quarantine". | `de_core/cli.py`, `e1/p5/cli.py` |
| E4 | Medium | Return codes are passed through unevenly: `engine extract` exits 0 whatever it prints; `engine gold facts` exits 0 on code 2 while `engine pipeline gold` exits 2; `validate` and `silver` only pass through 3 and 4. | `de_core/cli.py`, `e1/p1/cli.py` |
| E5 | Low | Raw tracebacks instead of a message: `engine pipeline gold` before `config apply` (ForeignKeyViolation on `ctl.run.pipeline_id`); `engine match review list` before the first `match run` (`UndefinedTable ctl.match_review`); `engine drift-check` with an invalid config (`ConfigError`). | as listed |
| E6 | Low | `engine db upgrade` prints nothing: `migrations/env.py` never applies `alembic.ini`'s logging config. | `migrations/env.py` |
| E7 | Low | `python -m e1.contracts.policy --help` ignores `--help` and runs the check; `streaming.smoke`, `streaming.cdc_smoke`, `streaming.ops.price_e2e` run straight away on `--help`. | those modules |
| E8 | Low | `engine db upgrade` fails on a SQL_ASCII database (`initdb` without UTF-8): `TypeError: cannot use a string pattern on a bytes-like object`. `tests/conftest.py` runs plain `initdb`. Workaround in [troubleshooting](troubleshooting.md). | `migrations/`, `tests/conftest.py` |

## Deployment and environment

| # | Severity | Issue | Where |
|---|---|---|---|
| V1 | High | The Airflow image copies and installs only `de_core` and `e1`, but the callables find `specs/` and `sql/` next to the package, so P1 and P2 tasks can't load their configs or SQL in the container. `data/landing/dld` is not mounted either. (From reading the code; not run, no Docker here.) | `airflow/Dockerfile`, `docker-compose.airflow.yml` |
| V2 | High | Inside the Airflow containers `E1BANK_DSN` comes from `.env` with host `localhost`, which doesn't reach the database (`postgres:5432` in compose). The callables read `E1BANK_DSN`; the `AIRFLOW_CONN_*` entries in `.env.example` are read by nothing. | `.env.example`, `docker-compose.airflow.yml`, `e1/orchestration/*` |
| V3 | Medium | Passwords disagree: `.env.example` uses `change-me`, while the Makefile `INSPECT_DSN` default and the streaming jobs' built-in DSNs assume `e1bank`. Copying `.env.example` breaks them. | `Makefile`, `streaming/*`, `.env.example` |
| V4 | Medium | The Inspector reads `INSPECT_DSN`, then `E1_DSN`; every other tool uses `E1BANK_DSN`, and `E1_DSN` is used nowhere else. | `de_core/inspect/settings.py` |
| V5 | Low | `make install` installs `.[dev]` only; CI and `de-inspect serve` need `.[dev,api]`. | `Makefile` |
| V6 | Low | `make types` fails with numpy 2.5: mypy targets `python_version = "3.11"`, and numpy's stubs use 3.12 syntax. CI pins an older numpy through the resolver, so it passes there. | `pyproject.toml` (`[tool.mypy]`) |
| V7 | Low | The P6 bundle variable `source_root` has no default and no target sets it (pass `--var`). The P3 bundle's base catalog default `e1_bank` is not a Terraform catalog (the dev/prod targets override it). | `spark/e1_p6/databricks.yml`, `spark/e1_p3/databricks.yml` |
| V8 | Low | `E1_DLD_LANDING`, `E1_ALERT_WEBHOOK` and `DUBAI_PULSE_*` are read by the code but missing from `.env.example`. | `.env.example` |

## Configuration accepted but not used

| # | Issue | Where |
|---|---|---|
| C1 | `alerts:` in `pipeline.yaml` is validated but nothing acts on it; P1 lists an `email` hook that no code implements, and `ctl_run_failed` only logs. | `de_core/config/models.py`, `e1/orchestration/alerts.py` |
| C2 | `entities[].passthrough` and `entities[].quality_profile` are never read. The gold keys `kind`, `scd`, `natural_key`, `grain`, `unknown_member`, `inferred_members`, `partition`, `depends_on` are only validated or descriptive. | `de_core/config/*` |
| C3 | `load_type: cdc` is accepted, but the extractor treats it like `full`. | `de_core/extract/*` |
| C4 | The P1 `pipeline.yaml` `gold:` block names `build: sql/gold/dim_date.sql`, which doesn't exist (the real file is `sql/e1/p1/gold/refresh/010_dim_date.sql`). It is never executed today, but would fail if `engine pipeline gold` were pointed at P1. | `specs/E1-uae-bank/P1-core-banking-batch/pipeline.yaml` |
| C5 | `specs/E1-uae-bank/P5-counterparty-master/match/pipeline.yaml` is not pipeline v2, so `engine config validate` rejects it; its `schedule: after e1/gold/daily` isn't wired to any DAG. | P5 spec |
| C6 | The `sink` reconciliation layer is allowed by the check constraint but nothing writes it; `setup_logging` (JSON logs) is never called by the `engine` CLI. | `migrations/`, `de_core/observe/logging.py` |

## Coverage gaps

| # | Gap |
|---|---|
| G1 | No DAG schedules P5 (GLEIF load, matching) or `engine reconcile-keys`. |
| G2 | Nothing writes `gov.contract_test_result`, `gov.cost_daily` or `gov.drift_check`. |
| G3 | P5 never sets `gold.bank_quarter.counterparty_sk` or `gold.fact_property_transaction.developer_sk`, though their DDL comments say "until P5". |
| G4 | The catalog, contracts, masks and backups cover only the 18 P1 tables. P2–P5 PII columns (CFPB complaint narrative, DLD broker phone and email) and `gold.agg_customer_segment` are not covered. |
| G5 | `cdc_to_silver` is missing from the consumer-lag jobs. |
| G6 | The gold API's `/complaints/summary` still returns 501 "arrives with P2 gold (E1-PR-16)", but that gold exists now. |

## Stale text

Docstrings and comments that describe work as pending after it landed: `e1/p1/__init__.py`
("facts follow in PR-10"), `e1/replay/cli.py` and `data/README.md` ("mounted by a later PR"),
`e1/orchestration/dag_spec.py` ("switch to that import once merged"), `e1/p3/landing.py`,
`e1/p5/lock.py`, `e1/p5/scoring.py`, the P5 match spec header, `streaming/coinbase/logs.py`, and the
intro of `spark/e1_p3/README.md`. Also: the P5 `standardise` step message is a Python dict repr,
not JSON, and `engine gold facts` prints "silver runs 5..4" when there is nothing new.

Fixed in this docs PR: the wrong DAG ids in [the backfill runbook](../e1/runbooks/backfill.md), the
run-params key in [the inspector spec](../inspector/SPEC.md), and the bare `replay` commands in
`streaming/README.md`.
