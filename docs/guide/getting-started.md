# Getting started

This guide takes you from a fresh clone to a working P1 pipeline on your machine: install the
package, start Postgres, create the schemas, replay a small Berka test bank, load exchange rates,
run the engine, read the results in `ctl`, silver and gold, and open the Pipeline Inspector. Every
command below was run while writing this guide (Python 3.13, Postgres 16, no Docker) and the
output shown is the real output, unless a step is marked **not run here**. Terms such as bronze,
watermark and quarantine are explained in the [glossary](glossary.md).

## Contents

- [What you need](#what-you-need)
- [1. Install](#1-install)
- [2. Configure the environment](#2-configure-the-environment)
- [3. Start Postgres](#3-start-postgres)
- [4. Create the schemas](#4-create-the-schemas)
- [5. Replay the test bank into src](#5-replay-the-test-bank-into-src)
- [6. Load exchange rates](#6-load-exchange-rates)
- [7. Run the P1 pipeline](#7-run-the-p1-pipeline)
- [8. Look at what it wrote](#8-look-at-what-it-wrote)
- [9. Move the clock and run again](#9-move-the-clock-and-run-again)
- [10. Open the Pipeline Inspector](#10-open-the-pipeline-inspector)
- [11. Run the checks and tests](#11-run-the-checks-and-tests)
- [Where to go next](#where-to-go-next)
- [What can go wrong](#what-can-go-wrong)

## What you need

| Tool | Version | Needed for |
|---|---|---|
| Python | 3.11 or newer (`requires-python = ">=3.11"`; CI uses 3.12) | Everything |
| Postgres | 16 (Docker image `postgres:16`, or a local install) | The warehouse and the tests |
| Docker with Compose | any recent | `make up`, Airflow, streaming, inspector container (optional for this guide) |
| Node.js and npm | Node 20 or newer (built here with Node 22) | Building the inspector app (optional) |
| Git | any | Cloning |

## 1. Install

```bash
git clone https://github.com/Sha-Hifzan-Razzakh/data-engineering.git
cd data-engineering
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -e ".[dev,api]"
pre-commit install
```

Install `[dev,api]`, not only `[dev]`: the `api` extra brings `uvicorn` (for `de-inspect serve`
and the gold API) and `psycopg-pool`. CI installs the same pair, and so does `make install`
(`pip install -e ".[dev,api]"` and `pre-commit install`). Other extras:
`spark` (PySpark and Delta), `stream` (Kafka, Avro, RabbitMQ clients), `match`, `azure`.

Check the two command-line tools:

```console
$ engine version
0.1.0
$ engine --help | head -5
Usage: engine [OPTIONS] COMMAND [ARGS]...

  de_core pipeline engine

Options:
```

The fresh-venv install `pip install -e ".[dev,api]"` was tested here and finished with exit 0.
Every command is listed in the [CLI reference](cli-reference.md).

## 2. Configure the environment

```bash
cp .env.example .env               # git-ignored; change the passwords on a shared machine
set -a; . ./.env; set +a           # export the values into this shell
echo "$E1BANK_DSN"
```

`.env.example` sets `E1BANK_DSN=postgresql://e1bank:e1bank@localhost:5432/e1bank`, the same
user, password and database that `docker-compose.yml`, the Makefile, the Inspector and the
streaming jobs use by default, so a copied `.env` works with all of them. Almost every `engine`
command reads `E1BANK_DSN`, and the P1 config uses it too (`source.connection: ${E1BANK_DSN}`).
If you change `E1BANK_PASSWORD`, change the password in `E1BANK_DSN` with it (and do it before
the first `make up`: the volume keeps the password it was created with). `.env.example` lists
every environment variable the repo reads, each with a comment; all are described in the
[configuration reference](configuration-reference.md#environment-variables).

## 3. Start Postgres

### Option A: Docker (recommended)

**Not run here** (no Docker daemon in the sandbox used for this guide).

```bash
make up            # = docker compose up -d
docker compose ps  # wait until postgres is "healthy"
```

`docker-compose.yml` starts `postgres:16` on port 5432 with `wal_level=logical` (needed later
by the CDC stream), using `E1BANK_USER`, `E1BANK_PASSWORD` and `E1BANK_DB` from `.env` (default
`e1bank`/`e1bank`/`e1bank` when `.env` is absent). `make down` stops it and keeps the `pgdata`
volume.

### Option B: a local Postgres without Docker

This is what was run for this guide (Ubuntu, Postgres 16 from apt). The cluster ran on port 5433
because 5432 was taken; use 5432 if it is free and change the DSN to match.

```bash
sudo apt-get install -y postgresql-16          # if missing
sudo -u postgres /usr/lib/postgresql/16/bin/initdb -D /tmp/pg/data -U postgres --auth=trust \
    -E UTF8 --locale=C.UTF-8
sudo -u postgres /usr/lib/postgresql/16/bin/pg_ctl -D /tmp/pg/data \
    -o "-p 5433 -c wal_level=logical" -l /tmp/pg/server.log start
psql -h localhost -p 5433 -U postgres \
    -c "CREATE ROLE e1bank LOGIN SUPERUSER PASSWORD 'e1bank'" \
    -c "CREATE DATABASE e1bank OWNER e1bank"
export E1BANK_DSN=postgresql://e1bank:e1bank@localhost:5433/e1bank
```

```console
CREATE ROLE
CREATE DATABASE
```

Keep `-E UTF8`: without it `initdb` under a `C`/`POSIX` locale makes a `SQL_ASCII` cluster, and
`engine db upgrade` refuses a database that is not UTF8 (step 4).

The role is a superuser to match the Docker image, where `POSTGRES_USER` is a superuser. A
superuser is not required for the steps in this guide, but `de-inspect demo --create` needs a
role that may create databases.

## 4. Create the schemas

```console
$ engine db upgrade
INFO  [alembic.runtime.migration] Context impl PostgresqlImpl.
INFO  [alembic.runtime.migration] Will assume transactional DDL.
INFO  [alembic.runtime.migration] Running upgrade  -> 0001, Schemas and control tables for Epic 1.
INFO  [alembic.runtime.migration] Running upgrade 0001 -> 0002, Replayed core-banking source (src) and the replay staging schema.
INFO  [alembic.runtime.migration] Running upgrade 0002 -> 0003, API extract log and response schema snapshots (P2 columns tab).
INFO  [alembic.runtime.migration] Running upgrade 0003 -> 0004, Transactional outbox and CDC prerequisites for P4.
$ psql "$E1BANK_DSN" -c "select version_num from public.alembic_version"
 version_num 
-------------
 0004
(1 row)
```

`engine db upgrade` logs each revision it applies (to stderr) and prints nothing more when the
database is already at the head. It applies four Alembic migrations: the schemas
`src`, `bronze`, `silver`, `gold`, `quarantine`, `ctl`, `stage` and the `ctl` control tables
(`0001`), the Berka `src` and `replay` tables (`0002`), `ctl.api_extract` and
`ctl.schema_snapshot` (`0003`), and `src.outbox` (`0004`).

Validate the P1 config while you are here:

```console
$ engine config validate specs/E1-uae-bank/P1-core-banking-batch/pipeline.yaml
e1_p1_core_banking: 8 entities, hash be1578b0b5c462554d71ff7f5f3ba826379c0d8c6dbcd86f1e7966dc8e8d942e
```

## 5. Replay the test bank into src

P1 reads a "live" core-banking source: the `src` schema, filled one day at a time by the Berka
**replay**. The repo ships a tiny fixture bank in `tests/e1/replay/fixtures/` (the same eight
`.asc` files as the real dataset, a few rows each), which is enough to see every step.

```console
$ engine replay init --data-dir tests/e1/replay/fixtures
replay staged: {'district': 2, 'account': 3, 'client': 4, 'disposition': 4, 'standing_order': 2, 'transaction': 11, 'loan': 2, 'card': 1}
district                2
account                 3
client                  4
disposition             4
standing_order          2
transaction            11
loan                    2
card                    1
$ engine replay advance --days 3
replayed 2021-01-01 to 2021-01-03
replayed 3 day(s): 2021-01-01 to 2021-01-03
$ engine replay status
replay date      2021-01-03
staged range     2021-01-01 to 2021-03-05
days remaining   61
transactions     4 of 11
```

Berka dates are shifted by 28 years, so 1993 becomes 2021. To use the full dataset (1,056,320
transactions) instead, follow [data/README.md](../../data/README.md) and pass
`--data-dir data/berka`.

## 6. Load exchange rates

Gold converts Czech koruna amounts to AED, so `silver.fx_rate_daily` must cover the replay
dates. `engine fx bootstrap` downloads ECB rates, or reads a file with `--csv`. Offline, write a
synthetic ECB file with the helper the tests and the inspector demo use:

```console
$ python -c "from datetime import date; from pathlib import Path; from e1.p1.ecb_synth import write_synthetic_ecb; write_synthetic_ecb(Path('data/ecb_synthetic.csv'), date(2020, 12, 1), date(2022, 12, 31))"
$ head -3 data/ecb_synthetic.csv
KEY,FREQ,CURRENCY,CURRENCY_DENOM,EXR_TYPE,EXR_SUFFIX,TIME_PERIOD,OBS_VALUE,OBS_STATUS
EXR.D.USD.EUR.SP00.A,D,USD,EUR,SP00,A,2020-12-01,1.0831,A
EXR.D.CZK.EUR.SP00.A,D,CZK,EUR,SP00,A,2020-12-01,26.273,A
$ engine fx bootstrap -p specs/E1-uae-bank/P1-core-banking-batch/pipeline.yaml \
    --csv data/ecb_synthetic.csv --start 2021-01-01 --end 2022-12-31
run 1: 1088 ECB observations, 2190 daily rows, inserted 2190, updated 0
```

The rates in this file are made up (a smooth wave); use them only locally. `data/` is
git-ignored except its README. With network access, leave out `--csv` to read the real ECB API
(**not run here**).

## 7. Run the P1 pipeline

```console
$ engine run specs/E1-uae-bank/P1-core-banking-batch/pipeline.yaml
rule e1_p1_core_banking.D01a: fixed 1 rows of district (MISSING_VALUE)
rule e1_p1_core_banking.D01b: fixed 1 rows of district (MISSING_VALUE)
run 2 (incremental): return code 0
extract transaction      read         4
extract account          read         2
extract client           read         3
extract disposition      read         3
extract loan             read         0
extract card             read         0
extract standing_order   read         1
extract district         read         2
silver  district         staged         2
silver  account          staged         2
silver  client           staged         3
silver  transaction      staged         4
silver  disposition      staged         3
silver  loan             staged         0
silver  standing_order   staged         1
silver  card             staged         0
gold    19 steps, 2,574 rows
```

What happened, step by step (details in [Architecture](architecture.md#the-run-lifecycle-engine-run)):

1. The engine took the pipeline lock, wrote the config into `ctl`, and opened run 2.
2. It compared `src` with `contract.yaml` (no drift).
3. It read every row changed after the watermark (all rows, on a first run) into bronze.
4. The quality profile ran. Rules `D01a` and `D01b` **fixed** the `?` values in one district row
   (set to NULL and raised a `_missing` flag), which is why those two lines are printed.
5. Silver got the typed, translated rows (MERGE on the primary key).
6. Gold got the dimensions, facts, daily balance snapshot and monthly aggregate (19 steps;
   2,574 rows, mostly `dim_date`).
7. The watermark moved, and the run closed with return code 0.

The exit code is the return code (0 here). See [CLI reference](cli-reference.md#exit-codes).

## 8. Look at what it wrote

Runs (`ctl.run`):

```console
$ psql "$E1BANK_DSN" -c "select run_id, status, return_code, rows_read, rows_written, rows_quarantined from ctl.run order by run_id"
 run_id |  status   | return_code | rows_read | rows_written | rows_quarantined 
--------+-----------+-------------+-----------+--------------+------------------
      1 | succeeded |           0 |         0 |         2190 |                0
      2 | succeeded |           0 |        15 |           15 |                0
(2 rows)
```

Run 1 is the FX bootstrap; run 2 is the engine run. Silver transactions, with the Czech codes
translated through `code_map.yaml`:

```console
$ psql "$E1BANK_DSN" -c "select trans_id, account_id, trans_date, direction, amount_czk, balance_czk from silver.transaction order by trans_id"
 trans_id | account_id | trans_date | direction | amount_czk | balance_czk 
----------+------------+------------+-----------+------------+-------------
      100 |          1 | 2021-01-01 | credit    |    1000.00 |     1000.00
      101 |          2 | 2021-01-02 | credit    |     500.00 |      500.00
      102 |          1 | 2021-01-03 | debit     |     200.00 |      800.00
      103 |          1 | 2021-01-03 | debit     |      50.00 |      750.00
(4 rows)
```

Other useful places:

| Look at | Query |
|---|---|
| Steps of a run | `select step_no, step, entity, return_code, rows from ctl.step_log where run_id = 2 order by step_no` |
| Watermarks | `select entity, last_value, last_run_id from ctl.watermark order by entity` |
| Observations | `select entity, metric, value, expected_low, expected_high, breached from ctl.observation order by observed_at desc limit 20` |
| Quarantine | `select rule_id, reason, status, count(*) from quarantine.transaction group by 1, 2, 3` |
| Gold tables | `\dt gold.*` |

All `ctl` columns are explained in the [control schema reference](control-schema-reference.md).

## 9. Move the clock and run again

```console
$ engine replay advance --days 30
replayed 2021-01-04 to 2021-02-02
replayed 30 day(s): 2021-01-04 to 2021-02-02
$ engine run specs/E1-uae-bank/P1-core-banking-batch/pipeline.yaml
rule e1_p1_core_banking.D01a: fixed 1 rows of district (MISSING_VALUE)
rule e1_p1_core_banking.D01b: fixed 1 rows of district (MISSING_VALUE)
observation outside its band
observation outside its band
observation outside its band
observation outside its band
observation outside its band
run 3 (incremental): return code 0
extract transaction      read         9
extract account          read         3
extract client           read         4
extract disposition      read         4
extract loan             read         2
extract card             read         1
extract standing_order   read         2
extract district         read         2
silver  district         staged         2
silver  account          staged         3
silver  client           staged         4
silver  transaction      staged         9
silver  disposition      staged         4
silver  loan             staged         2
silver  standing_order   staged         2
silver  card             staged         1
gold    19 steps, 108 rows
observe transaction:volume = 9.0 outside [2.0, 6.0]
observe transaction:p95:amount_czk = 16599.999999999996 outside [462.5, 1387.5]
observe loan:volume = 2.0 outside [0.0, 0.0]
observe card:volume = 1.0 outside [0.0, 0.0]
observe standing_order:volume = 2.0 outside [0.5, 1.5]
```

Two things to notice:

- **Observations.** Thirty days at once is far more than the one earlier run, so the volume and
  distribution observations leave their bands (median of earlier runs ±50%). They are warnings
  in `ctl.observation`; the return code stays 0.
- **The overlap.** The transaction count read is 9, not 5: the replay stamps `updated_at` with
  the current time, and P1 re-reads 5 minutes before the watermark (`watermark.overlap: 5m`).
  Run the pipeline again straight away and it reads the same rows and writes nothing new to
  gold, because the MERGE is idempotent:

```console
$ engine run specs/E1-uae-bank/P1-core-banking-batch/pipeline.yaml
...
run 4 (incremental): return code 0
...
gold    19 steps, 0 rows
$ psql "$E1BANK_DSN" -c "select count(*) as facts, sum(amount_czk) as czk, sum(amount_aed) as aed from gold.fact_transaction"
 facts |   czk    |   aed   
-------+----------+---------
     9 | 25152.50 | 3873.18
(1 row)
```

Gold matches silver: 9 transactions, 25,152.50 CZK. `engine gold facts` prints the same
reconciliation (see the [CLI reference](cli-reference.md#engine-gold-facts)).

## 10. Open the Pipeline Inspector

The inspector is a read-only web app over `ctl` and the layer tables. The quickest way to see
every screen filled is the demo database, built by running the real engine over the fixture bank
(with failed, resumed, skipped, quarantine and backfill runs):

```console
$ make inspect-demo INSPECT_DEMO_DSN=postgresql://postgres@localhost:5433/e1_inspect_demo
de-inspect demo --dsn postgresql://postgres@localhost:5433/e1_inspect_demo --create
WARNING:de_core.engine.run:pipeline locked; run skipped
...
P1 runs [2, 3, 4, 5, 6, 7, 9, 10, 11]; failed 4; resumed 5;
skipped 6; quarantine 7;
backfill 9; rebuild 10
P2 runs [12, 13, 14]; backfills [1, 2]
```

(About 30 seconds. The default `INSPECT_DEMO_DSN` is
`postgresql://postgres@localhost:5432/e1_inspect_demo`.) Then build the app and serve it:

```console
$ make inspect-app            # cd inspector && npm ci && npm run build
...
✓ built in 1.29s
$ INSPECT_DSN=postgresql://postgres@localhost:5433/e1_inspect_demo de-inspect serve --port 8197
INFO:     Started server process [3806]
INFO:     Waiting for application startup.
INFO:     Application startup complete.
INFO:     Uvicorn running on http://127.0.0.1:8197 (Press CTRL+C to quit)
```

Port 8197 was used in the sandbox; the default is 8090, so normally you open
http://localhost:8090/inspect/. From another shell, the API answers:

```console
$ curl -s localhost:8197/api/v1/inspect/health
{"status":"ok","db":"ok","version":"0.1.0"}
```

(The app build was tested on a copy of `inspector/`.) To inspect your own database instead, run
`make inspect`: `de-inspect` and the Makefile fall back to `E1BANK_DSN` when `INSPECT_DSN` is unset.
PII columns are masked unless `INSPECT_SHOW_PII=true`. Every screen is described in the
[inspector user guide](inspector-user-guide.md).

## 11. Run the checks and tests

```console
$ make lint
ruff check .
All checks passed!
ruff format --check .
420 files already formatted
```

```bash
make test           # pytest; database tests start a temporary Postgres 16 cluster
make test-slow      # also the slow tests (full Berka data with BERKA_DATA_DIR)
make types          # mypy --strict over de_core and e1
```

Database tests need either `initdb` on the machine (they start a throwaway cluster; as root
they run it as the `postgres` OS user) or `E1_TEST_DSN` pointing at a server where they may
create databases. Run here with the local cluster:

```console
$ E1_TEST_DSN=postgresql://postgres@localhost:5433/postgres python -m pytest -q
...
947 passed, 9 skipped, 51 errors in 380.03s (0:06:20)
```

The 51 errors were all Spark tests (`tests/e1/p3`, `tests/streaming/spark`) in a sandbox that
cannot download the Delta Lake jars from Maven; `tests/streaming/spark/test_job.py` alone passes
(4 passed). Without the `spark` extra and network access, expect the same.

`make types` checks with `python_version = "3.12"` (`[tool.mypy]`), the version CI and the
images run: numpy 2.5 ships stubs with 3.12-only syntax that mypy cannot read when it targets
3.11. Ruff (`target-version = "py311"`) still rejects 3.12-only syntax in the repo's own code.

## Where to go next

| Goal | Read |
|---|---|
| Understand the parts | [Architecture](architecture.md) |
| Run every pipeline (P1-P6) | [Pipelines](pipelines/README.md) |
| Operate: retries, quarantine, backfills, recovery | [Operations manual](operations-manual.md) |
| Look up a command or a config key | [CLI reference](cli-reference.md), [Configuration reference](configuration-reference.md) |
| Add a pipeline, entity, rule or DAG | [Developer guide](developer-guide.md) |
| Start Airflow (**not run here**) | `docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d`, then http://localhost:8080; see [airflow/README.md](../../airflow/README.md) |
| Start the streaming stack (**not run here**) | `docker compose -f docker-compose.yml -f docker-compose.stream.yml up -d --build --wait`; see [streaming/README.md](../../streaming/README.md) |
| Deploy to Azure and Databricks (**not run here**) | [infra/README.md](../../infra/README.md), [P3](pipelines/p3-databricks-lakehouse.md) and [P6](pipelines/p6-governance-and-serving.md) guides |

## What can go wrong

| Symptom | Cause | Fix |
|---|---|---|
| `Invalid value: pass --target-dsn or set E1BANK_DSN` (exit 64) | `E1BANK_DSN` not exported in this shell | `set -a; . ./.env; set +a` or `export E1BANK_DSN=...` |
| `error: DatabaseEncodingError: database 'e1bank' uses encoding SQL_ASCII; the warehouse needs UTF8 ...` from `engine db upgrade` (exit 4) | The cluster was created by `initdb` without `-E UTF8` under a `C` locale | Recreate the database with `createdb -E UTF8 -T template0 --locale=C.UTF-8 e1bank`, or the cluster with `initdb -E UTF8 --locale=C.UTF-8` |
| `password authentication failed for user "e1bank"` | The password in `E1BANK_DSN` differs from the one the Postgres volume was created with (`E1BANK_PASSWORD` at the first `make up`; `e1bank` by default) | Use the password the volume was created with, or `make down`, `docker volume rm` the `pgdata` volume and `make up` again |
| `failed to connect to the docker API` on `make up` | Docker not running | Start Docker, or use [Option B](#option-b-a-local-postgres-without-docker) |
| ``Invalid value: replay not initialised: run `replay init` first`` | `engine replay init` not run on this database | Run `init` first |
| `Invalid value: replay already initialised; pass reset=True to start over` | `init` run twice | Add `--reset` (wipes `src` and staging) |
| `nothing to replay: the clock is at the last staged day` | The fixture bank ends on 2021-03-05 | `engine replay init --reset --data-dir ...` to start over, or load the full dataset |
| ``no CZK rate in silver.fx_rate_daily for ... (run `engine fx bootstrap` first)`` | FX rates do not cover the replay dates | Run `engine fx bootstrap` for the range (step 6) |
| `error: the database already has a ctl schema` from `de-inspect demo` | The demo needs an empty database | Pick a new database name or drop the old one |
| `install the api extra: pip install -e ".[api]"` from `de-inspect serve` | Installed with `pip install -e ".[dev]"` | `make install` or `pip install -e ".[dev,api]"` |
| `make inspect` cannot connect | `INSPECT_DSN` (or, when unset, `E1BANK_DSN`) is not exported or has the wrong password | `export E1BANK_DSN=...` or `make inspect INSPECT_DSN=...` |

More symptoms are in [Troubleshooting](troubleshooting.md).
