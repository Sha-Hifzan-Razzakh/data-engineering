# data-engineering

Personal data engineering workspace: pipelines, ETL, SQL, Spark, Airflow and experiments.

## Layout

| Folder | What goes here |
|---|---|
| `pipelines/` | Python ETL/ELT code: extract, transform, load modules and shared helpers |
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
pip install -e ".[dev]"
pytest
```

## Conventions

- Secrets live in `.env` (never committed); copy `.env.example` to start.
- One pipeline per subfolder under `pipelines/`, each with its own `README.md`.
- Pipelines should be idempotent: re-running a load must not duplicate rows.
