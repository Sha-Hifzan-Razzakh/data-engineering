# Troubleshooting

Symptom → cause → fix tables for everything that commonly goes wrong: setup and the database,
engine runs, return codes, quarantine, gold, schema drift, key reconciliation, backfills, API
pipelines, the replay, Airflow, the Inspector, streaming and CI. Error texts are copied from the
code (and most were reproduced on a local database), so you can search this page for the message
you see. For how things are meant to work, see the [operations manual](operations-manual.md);
for the tables named here, the [control schema reference](control-schema-reference.md).

## Contents

1. [First moves for any failure](#first-moves-for-any-failure)
2. [Exit codes](#exit-codes)
3. [Setup and the database](#setup-and-the-database)
4. [Configuration](#configuration)
5. [Runs and the engine](#runs-and-the-engine)
6. [Return code 3](#return-code-3)
7. [Quarantine](#quarantine)
8. [Gold (P1)](#gold-p1)
9. [Observations](#observations)
10. [Schema drift](#schema-drift)
11. [Hard deletes (reconcile-keys)](#hard-deletes-reconcile-keys)
12. [Backfills](#backfills)
13. [API pipelines](#api-pipelines)
14. [Replay](#replay)
15. [Airflow](#airflow)
16. [Inspector](#inspector)
17. [Streaming](#streaming)
18. [Tests and CI](#tests-and-ci)

---

## First moves for any failure

1. Find the run: `SELECT run_id, status, return_code, params FROM ctl.run WHERE pipeline_id = '<id>' ORDER BY run_id DESC LIMIT 5;`
2. Read its unhappy steps:
   `SELECT step_no, step, entity, status, return_code, left(message, 300) FROM ctl.step_log WHERE run_id = <id> AND (status <> 'succeeded' OR return_code > 0) ORDER BY step_no;`
3. A failed engine run has a `failed:<step>` row whose message is the exception, and
   `params.failed_step` names the step (`drift`, `schema_drift`, `extract`, `transform`, `observe`).
4. Or open the run in the Inspector (`/inspect/#/runs/<id>`): the Steps section marks failed
   steps with ✕.

---

## Exit codes

Every `engine` command that produces a return code exits with it (0-4). A **usage error** (bad
option, missing file, no DSN, `Invalid value: …`) exits **64**, never 2, so exit 2 always means
"nothing new / skipped". A configuration error or any other unexpected error prints one line and
exits 4; set `DE_DEBUG=1` to see the traceback. `ctl.run.status` follows the code for every
writer: 0 and 1 `succeeded`, 2 `skipped`, 3 and 4 `failed`.

| Symptom | Cause | Fix |
|---|---|---|
| Exit 64 | A usage error: read the `Usage:` line and the `Error` box on stderr | Fix the command line |
| `error: OperationalError: connection failed: … (set DE_DEBUG=1 for the traceback)`, exit 4 | An error the command does not turn into a return code (refused connection, SQL error). A run that was open is closed with code 4 | Read the message; `DE_DEBUG=1 engine …` for the full traceback |
| `configuration error: …` or `<command> failed: …`, exit 4 | A `ConfigError` (invalid `pipeline.yaml`, unknown entity, a missing prerequisite). Inside `engine run` it is also recorded as code 4 | Fix the configuration |
| `engine validate` / `engine silver` exit 1 | Some rows were quarantined, under the threshold | Review the quarantine; nothing blocks |

---|---|---|
| A script treats `engine …` exit 2 as "no new data", but nothing ran | Typer exits 2 for every usage error: a bad option, a missing file (`Invalid value for 'pipeline': file '…' does not exist.`), no DSN (`Invalid value: pass --target-dsn or set E1BANK_DSN`) | Read stderr; a usage error starts with `Usage:` and an `Error` box. Check `ctl.run` for a real skipped run |
| `engine run` exits 2 but `ctl.run` says `failed`, code 4 | A `ConfigError` raised inside the run (for example `run_extract reads postgres sources, not 'http_json'`, `code_map.yaml lacks domains …`) is recorded as code 4 and then reported by the CLI as `Invalid value: …` with exit 2 | Trust `ctl.run.return_code`. Fix the configuration |
| `engine pipeline entity`, `engine match run`, `engine config apply` or `engine reprocess` exit 1 with a traceback | An exception the command does not catch (refused connection, SQL error). Exit 1 is not "success with quarantine" here | Read the last line of the traceback |
| `engine validate` / `engine silver` exit 0 although some rows were quarantined | They exit 0 for codes 0, 1 and 2, and 3 or 4 otherwise | Read the printed `return code` line |

---

## Setup and the database

| Symptom | Cause | Fix |
|---|---|---|
| `Invalid value: pass --target-dsn or set E1BANK_DSN` | No target database | `export E1BANK_DSN=postgresql://e1bank:e1bank@localhost:5432/e1bank` (see `.env.example`) or pass `--target-dsn` / `--dsn` |
| `RuntimeError: Set E1BANK_DSN or pass a DSN to de_core.state.migrate` | Alembic run directly without a DSN | Use `engine db upgrade --dsn …` |
| `UndefinedTable: relation "ctl.pipeline" does not exist` | Migrations not applied | `engine db upgrade` |
| `Invalid value: src and replay schemas missing: run \`engine db upgrade\` first` | Same, for the replay | `engine db upgrade` |
| `engine db upgrade` fails with `DatabaseEncodingError: database 'e1bank' uses encoding SQL_ASCII; the warehouse needs UTF8 …` (exit 4) | The database encoding is `SQL_ASCII` (a cluster made by `initdb` under the C locale without `-E UTF8`); psycopg would return text as bytes | Create the database as UTF-8: `CREATE DATABASE e1bank ENCODING 'UTF8' TEMPLATE template0 LOCALE 'C.UTF-8';` (the compose and CI Postgres images are UTF-8 already) |
| `engine db upgrade` prints `INFO  [alembic.runtime.migration] …` lines | It logs each revision it applies (to stderr) | Expected; nothing more is printed when the database is already at the head |
| `connection failed: … Connection refused` | Postgres not running or wrong port | `make up` (compose Postgres), or fix the DSN |
| `ValueError: expected a postgresql:// DSN` | DSN in another form (key=value) | Use the URL form `postgresql://user:pass@host:port/db` |
| `bronze table bronze.berka__trans is append-only (UPDATE refused)` | Someone tried to change bronze. The trigger refuses UPDATE, DELETE and TRUNCATE for everyone | Never edit bronze. To redo silver or gold, use `engine run … --rebuild-layer silver` |
| `environment variable E1BANK_DSN is not set` when loading a pipeline | `pipeline.yaml` uses `${E1BANK_DSN}` in `source.connection` | Export it; `engine config validate` tolerates unset variables, the others don't |

---

## Configuration

| Symptom | Cause | Fix |
|---|---|---|
| `pipeline config is not valid YAML: …` / `cannot read pipeline config …` | Syntax error or wrong path | `engine config validate <path>` shows the field |
| `quality profile is not valid YAML` / `invalid quality profile: rules.3.column: …` | `quality.yaml` problem; the message names the field | Fix that field. Rule ids must be letters, digits and underscores; `reason` UPPER_SNAKE_CASE |
| `<kind> rule <id> needs column` (or `min or max`, `values`, `pattern`, `references`, `check`, `metric`) | A rule kind is missing its fields | Add them (see [configuration reference](configuration-reference.md)) |
| `statistical rule <id> can warn or fail, not quarantine` | Wrong action | Use `warn` or `fail` |
| `quality profile is for 'x', not pipeline 'y'` | `pipeline:` in `quality.yaml` does not match `pipeline.id` | Make them equal |
| `pipeline 'x' has no entities: run engine config apply` | A profile was applied before the config | `engine config apply <pipeline.yaml>` |
| `rule <id> names unknown entities: …` | `entity:` in a rule names an entity not in the pipeline | Fix the name or use `"*"` |
| `unknown rule '<r>' on <entity>.<column>` | An inline `rules:` shorthand that does not exist | Use `not_null`, `non_negative`, `positive`, `unique`, `allowed(A\|B)`, `regex(...)` |
| `<column>: unknown transform '<name>' (known: …)` | Transform not registered | Use one from the list, or add one ([developer guide](developer-guide.md#5-adding-a-transform)) |
| `columns use code_map domains [...] but no code_map.yaml` / `code_map.yaml lacks domains used by columns: …` | `code_map(<domain>)` used without a seed | Add the domain to `code_map.yaml` next to `pipeline.yaml` |
| `entities reference each other in a cycle: …` | `references:` between silver tables form a loop | Break the loop; parents must load before children |
| `entities point at tables excluded by discovery or absent: …` | `source.discovery` excludes the table, or it doesn't exist | Fix `include_tables` / `exclude_tables` or `source_table` |
| `unknown or disabled entities: …` / `unknown, disabled or silver-less entities: …` | `--entity` names an entity that is not enabled (or has no silver) | Check the name with `SELECT entity, enabled FROM ctl.pipeline_entity` |
| The Pipeline page shows `file differs from applied config` | `pipeline.yaml` on disk changed since the last apply | The next run applies it, or run `engine config apply` |

---

## Runs and the engine

| Symptom | Cause | Fix |
|---|---|---|
| `another run holds the pipeline lock: skipped (return code 2)` | Another `engine run` (or P1 gold build) of the pipeline is going | Wait. If no run should be going, find the holder: `SELECT pid, application_name, query_start FROM pg_stat_activity WHERE application_name LIKE 'de_core.%'`; `SELECT pg_terminate_backend(<pid>)` for a hung one |
| A run stays `running` forever in `ctl.run` | The process was killed (`kill -9`, container stop) before it could close the run. The lock was released when its session ended | Close it by hand: `UPDATE ctl.run SET status = 'failed', return_code = 4, ended_at = now() WHERE run_id = <id>;`. If it had landed bronze and is the latest engine run, the next `engine run` resumes it |
| `run N (incremental, resumed attempt 2)` when you expected a new run | The last engine run failed after bronze landed (code 4, or code 3 from gold), so it is resumed | Expected. `--no-resume` to start fresh |
| `run N ended with return code 3 because validation breached: not resumed …` | The last run breached in validation; resuming would re-validate the same bad bronze rows | Expected: a new run starts and re-reads the window. If the source row is still bad it returns 3 again; see [return code 3](#return-code-3) |
| A resumed run fails the same way every time | It re-processes the same bronze rows (code 4, or code 3 from gold) | Fix the cause (rates, code, source), or `--no-resume` |
| `Invalid value: a run is either a rebuild or a backfill, not both` | `--from`/`--to` with `--rebuild-layer` | Run them separately |
| `Invalid value: --rebuild-layer is gold or silver` | Another value | `gold` or `silver` |
| `Invalid value: not an ISO timestamp: …` | `--from` / `--to` format | e.g. `2026-12-01T00:00:00+00:00` |
| `watermark value '…' has no time zone` / `is not an ISO timestamp` | `ctl.watermark.last_value` edited by hand without an offset | Store an ISO timestamp with offset, e.g. `2026-12-14T12:27:14+00:00` |
| `transient error, retrying` in the log | A timeout, dropped connection, serialization failure or deadlock | Nothing: up to 3 attempts. If the run still fails, the cause is persistent |
| Every run re-reads rows it already loaded | The 5-minute `overlap` re-reads rows changed just before the watermark | Expected; MERGE marks them unchanged |
| `engine run` on an API pipeline: `run_extract reads postgres sources, not 'http_json'` | `engine run` is for Postgres sources only | Use `engine pipeline entity` and `engine pipeline gold` |
| `pipeline 'x' has no succeeded bronze run` (`engine silver`) | No run has landed bronze yet | `engine run` (or `engine extract`) first, or pass `--run-id` |
| `pipeline 'x' has no succeeded run to validate` (`engine validate`) | Same, for validation | Pass `--run-id` |
| `--from-stage but stages are missing: stage.…__src` | `engine silver --from-stage` with no stage table for an entity | Limit to the entity you reprocessed: `-e <entity>` |

---

## Return code 3

| Symptom | Cause | Fix |
|---|---|---|
| `validate` failed with `"quarantine_share": 0.18…, "threshold": 0.01`; `gold` skipped: `silver breached its quality threshold: gold not written` | More than 1% of the batch was quarantined. On small days one bad row is enough | Look at the rows. Fix the source or change the rule/threshold, then `engine run`: a validation breach is not resumed, so a new run re-reads the window |
| `rule:…R01@<entity>` row with `"breached": true` | The profile's statistical `quarantine_share` rule (R01) broke | As above |
| A `fail` rule counted rows (`rule … : N rows of … fail (fail)`) | `action: fail` rules keep the rows but close the gate | Fix the data or the rule |
| `gold:check` failed: `no CZK rate in silver.fx_rate_daily for 2021-01-01, …` | ECB rates not loaded for those days | `engine fx bootstrap -p <P1 pipeline.yaml> --start … --end …` (or `--csv` offline), then `engine run` (resumes) |
| `gold:check` failed: `gold does not reconcile with silver: account_balance:gold silver 3/23852.50 gold 3/24410.00` | Gold facts don't match silver counts or amounts | Usually a source edited outside the replay. `engine run … --rebuild-layer gold`; if it persists, compare `ctl.reconciliation` rows of entity `account_balance:gold` and `transaction:gold` |
| The watermark never moves | Every run returns 3 (or 4) | Fix the cause above; check `SELECT step, message FROM ctl.step_log WHERE step = 'watermark' ORDER BY run_id DESC LIMIT 3` |

---

## Quarantine

| Symptom | Cause | Fix |
|---|---|---|
| The same rows appear several times in `quarantine.<entity>` (data written before this was fixed) | Older versions appended a run's failing rows again on every `engine validate --run-id N`. Re-validating now replaces the run's `open` rows and never re-inserts `discarded` or `resolved` ones | Clean up old duplicates: `DELETE FROM quarantine.<entity> q USING quarantine.<entity> d WHERE q.run_id = d.run_id AND q.<key> = d.<key> AND q.quarantine_id > d.quarantine_id AND q.status = 'open';` |
| `engine reprocess` prints `checked 0` | No `open` rows (for that rule), or the table doesn't exist yet | Check `SELECT status, count(*) FROM quarantine.<entity> GROUP BY 1` |
| `entity 'x' has no quarantine table` | The entity has no silver table, so no quarantine table | Reprocess only entities with silver |
| `engine reprocess` on CFPB, FDIC or DLD: `error: quarantine.<table> is an API/file pipeline quarantine table …` (exit 64, no run opened) | API pipeline quarantine tables have no `quarantine_id`; reprocess supports engine-layout tables only | Fix the cause and reload the interval with `engine pipeline entity … --start … --end …`; mark old rows by hand (`UPDATE … SET status = 'resolved'`) |
| Reprocess resolved rows but they are not in silver | Reprocess only re-stages them | `engine silver -p <P> -e <entity> --from-stage --skip-drift-check` |
| Reprocess keeps rows `open` | They still fail the current rules | Fix the rule, or `--discard` |
| Quarantine counts per rule add up to fewer than the rules broken | Counts use each row's first rule (`rule_id`); `failed_rules` lists all | Query `unnest(failed_rules)` for every rule |

---

## Gold (P1)

| Symptom | Cause | Fix |
|---|---|---|
| `no ECB USD rate on or before <date> (first: …)` from `engine fx bootstrap` | The CSV or API range starts after `--start` | Start the download earlier (`fetch from at least … days earlier`) |
| `ECB returned 404 for …` / `ECB request failed: …` | ECB API problem or no network | Retry later, or use `--csv` with a file |
| `ECB CSV is missing columns […]` | Not an ECB `format=csvdata` file | Use the ECB csvdata layout (see `tests/e1/p1/fixtures/README.md`) |
| `gold    19 steps, 0 rows` | Nothing new since the last facts build (`gold.facts_state`) | Expected |
| Facts look stale after a backfill | The asset-scheduled `e1_gold_daily` did not run | `airflow dags trigger e1_gold_daily`, or `engine gold facts -p <P>` |

---

## Observations

| Symptom | Cause | Fix |
|---|---|---|
| `observe transaction:p50:amount_czk = 2.5 outside [200.0, 600.0]` and `observation outside its band` | The value is outside the median of the last 7 runs ± 50% | Read it: a tiny or unusual batch breaches easily. Breaches never change the code |
| `expected_low`/`expected_high` are null | No history yet (first runs) or no `freshness_max` | Expected; bands appear after the first succeeded runs |
| `freshness_s` breached | No change newer than `freshness_max` (15 minutes for P1) in silver | On the replay this means the clock didn't advance; check the DAG |
| Inspector "stale" entities | Watermark older than `freshness_max` | The pipeline isn't running or every run returns 3 |

---

## Schema drift

| Symptom | Cause | Fix |
|---|---|---|
| `breaking drift: source schema drift: src.loan: retyped duration smallint -> integer` (exit 4) | A contract column changed type at the source | If the change is real, update `contract.yaml` (and the column `type`), apply, run |
| `… dropped status` | A mapped column is gone | Agree the change with the source; update the contract and the mapping |
| `schema drift: new source columns` warning; bronze has a new column | `new_nullable_column: add_and_warn` | Map it in `pipeline.yaml` if you need it in silver |
| `source table src.x is missing` | Table renamed or dropped | Fix the source or the entity |
| `cannot read source contract …` | Bad `contract.yaml` | Fix the YAML |
| API: `SchemaDriftError` on a retyped field; `ctl.schema_snapshot` shows `new`/`missing` | The API changed a field | Update the entity's columns; see `ctl.schema_snapshot` |
| `<pipeline>.<entity>: retyped columns (silver.x.y: config …, table …)` from `engine tables ensure` | The config's type differs from the existing table | Alter the table by hand (tables are never dropped automatically), or set `dropped_or_retyped: warn` |

---

## Hard deletes (reconcile-keys)

| Symptom | Cause | Fix |
|---|---|---|
| `reconcile-keys failed: card: source returned no keys while silver has 1 rows; refusing to delete everything (pass allow_empty to override)` (exit 4) | The source table is empty or unreachable through the filter | Check the source. If it is truly empty, `--allow-empty` |
| `<entity>.<key>: key columns must map one source column as is` | A primary-key column has a transform or several sources | Key columns must map straight from the source |
| `key reconciliation reads a postgres source` | Run on an API pipeline | Not supported for API sources |
| Many rows `deleted` unexpectedly | The `source_filter` hides rows (P1: future `trans_date`) | Expected rows come back as `revived` when visible |

---

## Backfills

| Symptom | Cause | Fix |
|---|---|---|
| `backfill 1 has no interval starting 2026-11-01T00:00:00+00:00` | Intervals start at midnight **Asia/Dubai**, stored in UTC | Use `2026-10-31T20:00:00+00:00` for 1 November; copy from `engine backfill status` |
| `no backfill N` | Wrong id | `engine backfill list` |
| `Invalid value: --task is module.callable` / `cannot import …` | Bad `--task` | A DAG callable, e.g. `e1.p2.cfpb.load_complaints` |
| `to_date … is before from_date …` | Dates swapped | Swap them |
| Backfill stays `planned` | Intervals were run in Airflow but never recorded | `engine backfill record <id> --interval-start … --return-code …` per day |
| `engine backfill verify` exits 3, `duplicate natural keys: N` | A load is not idempotent | Stop further backfills; find the duplicates with `GROUP BY <keys> HAVING count(*) > 1` |
| A Berka interval returns 2 | `ctl.replay_interval` says that interval was already replayed (`done`) or the staged data ran out (`exhausted`) | Expected |
| The runbook names `e1_fdic_daily` / `e1_ecb_daily` | Those DAGs are `e1_fdic_weekly` and `e1_ecb_rates` | Use the ids in `airflow/config/dags/` |

---

## API pipelines

| Symptom | Cause | Fix |
|---|---|---|
| `GET https://… returned 429` / `returned 503` in a retry log | Rate limit or server error: transient, retried with backoff (honours `Retry-After`) | Nothing, unless it keeps failing; check the Airflow pool size |
| `GET https://… returned 404` (or another 4xx) | Permanent: bad URL, parameter or credentials | Fix the endpoint settings in `pipeline.yaml` |
| `silver.complaint already has rows: a bulk reload could revert newer API changes; pass allow_bulk_reload=True (--allow-bulk-reload) to load it anyway` | `--mode bulk` into a loaded table | Only if you mean it: `--allow-bulk-reload` |
| `set DUBAI_PULSE_CLIENT_ID and DUBAI_PULSE_CLIENT_SECRET for mode=api` | DLD API credentials missing | Set them, or load files from the landing folder |
| `entity 'x' has no http settings` / `has no bulk file settings` | Mode not configured for that entity | Use the other mode or add the settings |
| `set E1BANK_DSN (or pass dsn) to run P2 pipelines` | DAG callable without a DSN | Set `E1BANK_DSN` in the Airflow environment |
| `unknown FDIC endpoint 'x' (institutions, history)` / `unknown DLD dataset 'x' (…)` | Wrong task parameter | Use a listed value |
| A DLD file is skipped | `ctl.landing_file` already has its SHA-256 as `loaded` | Expected; same content is never loaded twice |
| `api`/`bronze` reconciliation `matches_source = false` | Rows landed ≠ the total the API reported | Look at `ctl.api_extract` for that run (pages, retries) |
| `engine pipeline gold` returns 2 | No silver `_run_id` newer than the last gold run | Expected |
| `pipeline gold failed: pipeline '…' is not registered in ctl.pipeline: run \`engine config apply …\` …` (exit 4) | `engine pipeline gold` before the pipeline was applied or loaded | `engine config apply <pipeline.yaml>` or `engine pipeline entity` first; no run is opened |

---

## Replay

| Symptom | Cause | Fix |
|---|---|---|
| `Invalid value: replay already initialised; pass reset=True to start over` | `engine replay init` twice | `engine replay init --data-dir … --reset` (wipes `src` and staging) |
| `Invalid value: missing Berka files in /tmp: district.asc, account.asc, …` | Wrong `--data-dir` | Point at the eight Berka `.asc` files (fixtures: `tests/e1/replay/fixtures`) |
| `replay not initialised: run \`replay init\` first` / `src.replay_clock is empty: run \`engine replay init\` first` | No replay clock | `engine replay init` |
| `replayed 0 day(s)` / `days remaining 0` | Staged data exhausted | Expected at the end of the dataset |
| Debezium slots keep WAL growing on quiet days | Outbox not pruned / heartbeat missing | `engine replay prune-outbox`; see [streaming](#streaming) |

---

## Airflow

| Symptom | Cause | Fix |
|---|---|---|
| `RuntimeError: e1.p2.cfpb.load_complaints returned code 4 (failure)` | The callable returned 4; `invoke` raises so Airflow retries | Read the task log above it, and the run in `ctl` |
| `TypeError: <callable> must return a return code 0-4, got None` | A callable did not return an int | Return a `ReturnCode` |
| `TaskCallableError: cannot import 'x' for 'x.y'` | Bad `callable:` in the DAG YAML or the package is not installed in the image | Fix the path; rebuild the image |
| Downstream tasks skipped, `ALERT {"kind": …quality gate…}` | The upstream returned a code in `short_circuit_on_return_code` (3) | Handle as [return code 3](#return-code-3) |
| A DAG doesn't appear | Its YAML fails validation (`DagSpecError` names the file and field) | `pytest tests/e1/orchestration -q` (no Airflow needed) shows it; `pytest tests/airflow -q` with Airflow installed checks the built DAGs |
| `e1_gold_daily` never runs | It runs on asset updates, not a clock | Trigger it, or check the upstream DAGs publish `e1/silver/berka` and `e1/silver/fx_rate_daily` |
| Callables fail with `connection refused` on `localhost:5432` | The Airflow containers got a `localhost` DSN: the image is older than the compose override, or `AIRFLOW_E1BANK_DSN` names `localhost` | `docker-compose.airflow.yml` sets `E1BANK_DSN` to the `postgres` service; start it together with `docker-compose.yml`, and point `AIRFLOW_E1BANK_DSN` at a host the containers can reach |
| `e1_dld_daily` can't archive a file (`PermissionError` under `_archive/`) | The containers run as `AIRFLOW_UID`, which can't write the mounted `data/landing/dld` | On Linux set `AIRFLOW_UID=$(id -u)` in `.env` |

---

## Inspector

| Symptom | Cause | Fix |
|---|---|---|
| `{"error": {"code": "DB_UNAVAILABLE", "message": "no database configured: set INSPECT_DSN or E1BANK_DSN"}}`; nav shows `API: …` in red | No DSN. The Inspector reads `INSPECT_DSN`, then `E1BANK_DSN` (then the deprecated `E1_DSN`), and none is set where the server runs | `export E1BANK_DSN=…` (or `INSPECT_DSN`), or `de-inspect serve --dsn …` |
| `/health` returns `{"status":"ok","db":"error",…}` | Database unreachable | Check the DSN and Postgres |
| `{"error": {"code": "UNAUTHORIZED", "message": "missing or wrong X-API-Key"}}` | `INSPECT_API_KEY` is set | Type the key in the nav's "API key" box, or send header `X-API-Key` |
| `http://localhost:8090/` returns 404 | `inspector/dist` not built, so the app is not mounted | `make inspect-app` (or `make inspect`), or use the Docker image |
| `{"error": {"code": "BAD_REQUEST", "message": "status must be one of running, succeeded, failed, skipped"}}` | Bad filter value in the URL | Use a listed value |
| `error: the database already has a ctl schema: build the demo on an empty one` | `de-inspect demo` on a used database | Use a fresh database name with `--create` |
| `error: the DSN names no database` | DSN without `/dbname` | Add the database name |
| Nav says `Fixture data (VITE_FIXTURES=1)` | The app was built or started with fixtures | Rebuild without `VITE_FIXTURES` |
| Values show `•••` | PII masking (`INSPECT_SHOW_PII` is false) | Expected; `INSPECT_SHOW_PII=true` only where allowed |
| Counts show `≈` | Tables over 100,000 rows use `pg_class.reltuples` | Expected; run `ANALYZE` for a better estimate |
| Quarantine rows show `–` for the id | API pipeline quarantine tables have no `quarantine_id` | Expected |

---

## Streaming

| Symptom | Cause | Fix |
|---|---|---|
| `python -m streaming.slot_guard` exits 2; `ctl.replication_slot.level = 'critical'` | A replication slot retains more than 1,536 MB of WAL (inactive consumer) | Restart the connector or consumer; check `active` |
| `ctl.stream_reconciliation.balanced = false` | Offsets consumed don't match rows applied + skipped + duplicates + dead letters | Inspect the batch; replay dead letters with `python -m streaming.spark.dlq_replay` |
| `ctl.stream_latency_check.breached` and `sustained` true | p95 commit-to-sink latency above target | Check consumer lag and the sink |
| New rows in `ctl.coinbase_sequence_gap` | Missed Coinbase messages on a websocket connection | Usually a reconnect; the producer resubscribes |

---

## Tests and CI

| Symptom | Cause | Fix |
|---|---|---|
| Database tests are skipped: `initdb not found and E1_TEST_DSN not set` | No local Postgres binaries | Install Postgres 16, or `export E1_TEST_DSN=postgresql://postgres:postgres@localhost:5432/postgres` |
| `running as root without a postgres OS user; set E1_TEST_DSN` | `initdb` refuses root | Run as a normal user or set `E1_TEST_DSN` |
| Many DB tests fail with `DatabaseEncodingError: … uses encoding SQL_ASCII` | `E1_TEST_DSN` points at a `SQL_ASCII` server (the temporary cluster is always created with `-E UTF8 --no-locale`) | Use a UTF-8 server (`initdb -E UTF8`) |
| Tests marked `slow` are skipped | They need `--run-slow` | `make test-slow` |
| Tests marked `spark` are skipped | `pyspark` not installed (main CI installs `.[dev,api]` only) | `pip install -e ".[dev,spark]"` with Java 17; the `spark` workflow runs them |
| CI `contracts` job: `--check` fails | `contracts/e1/*.odcs.yaml` or `spark/e1_p6/sql/governance.sql` are stale | `python -m e1.contracts.generate` and `python -m e1.governance.policy`, commit the output |
| CI `secrets` job fails | gitleaks found a secret | Remove it from the history; never commit `.env` |
| `ruff format --check` fails | Formatting | `make format` |
| `mypy`: `numpy/__init__.pyi: error: Type statement is only supported in Python 3.12 and greater` | A mypy config targeting 3.11 (numpy 2.5 stubs use 3.12 syntax) | The repo sets `[tool.mypy] python_version = "3.12"`; make sure you run mypy from the repo root so it reads `pyproject.toml` |
