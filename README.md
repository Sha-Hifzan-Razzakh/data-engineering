# data-engineering

Personal data engineering workspace: pipelines, ETL, SQL, Spark, Airflow and experiments.

## Layout

| Folder | What goes here |
|---|---|
| `de_core/` | Domain-free pipeline library shared by every epic (config, metadata, SQL generation, extract, load, validate, state, observe, errors) |
| `e1/` | Epic 1 code: UAE bank data platform |
| `specs/` | Specs per epic and project |
| `sql/` | SQL scripts: DDL, stored procedures, views, ad-hoc analysis (`ddl/`, `procs/`, `queries/`) |
| `spark/` | PySpark / Databricks jobs |
| `airflow/dags/` | Airflow DAG definitions |
| `streaming/` | Kafka / event-streaming producers and consumers |
| `notebooks/` | Exploration notebooks (keep outputs cleared before committing) |
| `data/` | Local sample data — ignored by git except `data/README.md` |
| `tests/` | pytest tests mirroring the folders above |

## Setup

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
make install
make lint types test
```

## Conventions

- Secrets live in `.env` (never committed); copy `.env.example` to start.
- Work lands through PRs into `epic/e1`; see `specs/E1-uae-bank/` and the PR plan.
- Database tests use a temporary Postgres cluster locally, or `E1_TEST_DSN` in CI.
- Pipelines should be idempotent: re-running a load must not duplicate rows.

## Pipeline Inspector

A read-only web app over the engine's `ctl` tables and the layer tables. It shows every pipeline
with its config, entities and data; every run step by step (attempts, rows per layer,
reconciliation, quarantine, observations against their bands, the rows it landed); entities;
quarantine; backfills; and DAG schedules. PII columns (`ctl.column_map.is_pii`) are masked
unless `INSPECT_SHOW_PII=true`. The contract is in [docs/inspector/SPEC.md](docs/inspector/SPEC.md).

| Command | Does |
|---|---|
| `make inspect-demo` | builds a demo database by running the real engine on the P1 fixture bank (needs an empty DB and a superuser) |
| `make inspect` | builds the app (`inspector/dist`) and serves app + API on http://localhost:8090/inspect/ for `INSPECT_DSN` |
| `make inspect-up` | the same in Docker, next to the base Postgres (`docker-compose.inspector.yml`) |
| `cd inspector && VITE_FIXTURES=1 npm run dev` | the app alone on fixture data, no API |

Settings: `INSPECT_DSN` (falls back to `E1_DSN`), `INSPECT_SHOW_PII`, `INSPECT_API_KEY` (when set,
API calls need `X-API-Key`), `INSPECT_REPO_ROOT`, `INSPECT_CORS_ORIGINS` (Vite dev server).
Use a read-only database role in production: the app never writes, and every query runs in a
read-only transaction with a 10 s statement timeout.
