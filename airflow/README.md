# Airflow 3 platform (E1-PR-12)

Airflow 3 with the LocalExecutor, and lineage sent to Marquez through OpenLineage. P2's DAG
factory (PR-13) and source DAGs (PR-15 to PR-19) run on this platform.

## Start

```bash
cp .env.example .env          # set AIRFLOW_JWT_SECRET and AIRFLOW_FERNET_KEY; on Linux AIRFLOW_UID=$(id -u)
docker compose -f docker-compose.airflow.yml up -d
# with the e1bank database from docker-compose.yml on the same network:
docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d
```

`airflow-init` migrates the metadata database and imports the API pools, then the other
services start.

| Service | URL |
| --- | --- |
| Airflow UI and REST API | http://localhost:8080 (local auth: every user is admin) |
| Marquez UI | http://localhost:3000 |
| Marquez API | http://localhost:5000 (admin and health: 5001) |

## What runs

| Service | Role |
| --- | --- |
| `airflow-db` | Airflow metadata database (Postgres 16) |
| `airflow-init` | Database migration, pool import |
| `airflow-apiserver` | UI, REST API and the task execution API |
| `airflow-scheduler` | Schedules and runs tasks (LocalExecutor) |
| `airflow-dag-processor` | Parses DAG files |
| `airflow-triggerer` | Runs deferred tasks |
| `marquez`, `marquez-web`, `marquez-db` | Lineage store and UI |

## Database, files and pools

The task callables read `E1BANK_DSN` and the API URLs in their pipeline specs; no Airflow
connections are used. The compose file sets `E1BANK_DSN` for every Airflow service to the
`postgres` service of `docker-compose.yml` (the `.env` value names `localhost`, which a
container can't use), so run pipelines with both compose files; `AIRFLOW_E1BANK_DSN` points the
containers at another database. The image holds `de_core`, `e1`, `specs/`, `sql/`,
`migrations/` and `alembic.ini` under `/opt/repo` (editable install), and `./data/landing/dld`
is mounted read-write at `/opt/repo/data/landing/dld` (`E1_DLD_LANDING`) for `e1_dld_daily`.
Secrets (`DUBAI_PULSE_CLIENT_ID`/`SECRET`) come from `.env`; nothing is stored in the image.

Pools in `airflow/config/pools.json` cap parallel calls per external API:
`cfpb_api` 2, `fdic_api` 2, `ecb_api` 1, `dubai_pulse_api` 1.

## How lineage reaches Marquez

The OpenLineage provider emits a START and COMPLETE event for every task run. Its transport is
set by `AIRFLOW__OPENLINEAGE__TRANSPORT` (HTTP to `http://marquez:5000/api/v1/lineage`) under
the namespace `e1_bank`. Each task's `inlets` and `outlets` (Assets) become input and output
datasets. Trigger `e1_platform_smoke` in the Airflow UI, then open Marquez: the job
`e1_platform_smoke.touch` appears with `e1bank.src.replay_clock` as input and
`e1bank.ctl.run` as output.

## Tests

- `tests/airflow/test_compose.py`: static checks on the compose file and pools (main CI).
- `tests/airflow/test_dag_integrity.py`: every DAG imports, no cycles, tags and owner set
  (the `airflow` workflow, which installs Airflow with its constraints file).
- The `airflow` workflow also validates both compose files together and builds the image.

## Not verified here

- The Dubai Pulse API host (`DUBAI_PULSE_BASE_URL`, default in the DLD spec) is a placeholder
  until access is granted.
- The stack was not started in the build sandbox (no Docker daemon); CI builds the image.
