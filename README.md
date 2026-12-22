# data-engineering

A data engineering portfolio built as one platform. Epic 1 is the data platform of a fictional
UAE bank, fed by public banking data: the Berka core-banking dataset (accounts, transactions,
loans), ECB exchange rates, CFPB complaints, FDIC bank data, Dubai Land Department property
transactions, GLEIF legal entities and Binance and Coinbase crypto prices. One shared,
config-driven pipeline engine (`de_core`) loads them through bronze, silver and gold layers in
Postgres, with Airflow scheduling, a Databricks lakehouse, Kafka streaming, counterparty
matching, governance and a read-only Pipeline Inspector on top.

## Architecture

```mermaid
flowchart LR
  subgraph Sources
    B[Berka replay]
    E[ECB]
    C[CFPB]
    F[FDIC]
    D[DLD]
    G[GLEIF]
  end
  subgraph PG[Postgres warehouse]
    BR[bronze] --> SV[silver] --> GD[gold]
    BR -.-> Q[quarantine]
    CTL[ctl audit]
  end
  B --> SRC[(src)]
  SRC -->|engine run| BR
  E & C & F & D & G -->|engine pipeline / task callables| BR
  AF[Airflow 3 DAG factory] -.schedules.-> BR
  SRC -->|Debezium CDC| K[Kafka + Spark streaming]
  GD -->|export| UC[Databricks Unity Catalog]
  GD --> API[Gold API]
  CTL --> INS[Pipeline Inspector]
  UC --> PBI[Power BI]
```

The full picture, the run lifecycle and every component are in
[docs/guide/architecture.md](docs/guide/architecture.md).

## Repository map

| Folder | What lives there |
|---|---|
| `de_core/` | The domain-free pipeline engine and the `engine` / `de-inspect` CLIs: config, metadata, extract, load, validate, transform, silver, engine (run lifecycle, lock, backfill), observe, errors, state, inspect |
| `e1/` | Epic 1 code: Berka replay, P1 FX and gold, P2 task callables, P3 lakehouse logic, P5 matching, orchestration (DAG factory), catalog, contracts, governance, recovery, serving (gold API) |
| `specs/E1-uae-bank/` | Pipeline configs per project: `pipeline.yaml`, `contract.yaml`, `quality.yaml`, `code_map.yaml` |
| `sql/` | Gold DDL and refresh SQL (`sql/e1/p1`, `p2`, `p5`), `sql/gold/agg_customer_segment*.sql`; `ddl/`, `procs/`, `queries/` are empty placeholders |
| `migrations/` | Alembic migrations (schemas, `ctl` tables, Berka `src`, outbox) |
| `airflow/` | DAG specs (`config/dags/*.yaml`), pools, the factory DAG file, Airflow image |
| `streaming/` | P4: Kafka topics, Debezium connectors, Avro schemas, Coinbase producer, Spark streaming jobs, RabbitMQ, ops scripts |
| `spark/` | Databricks Asset Bundles: `e1_p3` (treasury lakehouse), `e1_p6` (governance, recovery) |
| `infra/` | Terraform for Azure and Databricks Unity Catalog |
| `contracts/e1/` | ODCS data contracts for gold tables (generated) |
| `inspector/` | Pipeline Inspector front end (React + Vite) |
| `bi/e1/` | Power BI semantic model, documented as code |
| `docs/` | User guides (`docs/guide/`), Epic 1 data dictionary and runbooks (`docs/e1/`), inspector spec |
| `tests/` | pytest suites mirroring the folders above, with fixtures |
| `data/` | Local data, git-ignored except READMEs (Berka files go in `data/berka`) |
| `notebooks/` | Exploration notebooks (clear outputs before committing) |

## Quick start

Needs Python 3.11+ and Postgres 16 (Docker or local). The full walkthrough, with real output and
a no-Docker option, is [docs/guide/getting-started.md](docs/guide/getting-started.md).

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev,api]"
cp .env.example .env && set -a && . ./.env && set +a
make up                                                     # Postgres 16 in Docker
engine db upgrade                                           # schemas and ctl tables
engine replay init --data-dir tests/e1/replay/fixtures      # tiny Berka test bank
engine replay advance --days 3
python -c "from datetime import date; from pathlib import Path; from e1.p1.ecb_synth import write_synthetic_ecb; write_synthetic_ecb(Path('data/ecb_synthetic.csv'), date(2020, 12, 1), date(2022, 12, 31))"
engine fx bootstrap -p specs/E1-uae-bank/P1-core-banking-batch/pipeline.yaml --csv data/ecb_synthetic.csv --start 2021-01-01 --end 2022-12-31
engine run specs/E1-uae-bank/P1-core-banking-batch/pipeline.yaml   # prints "return code 0"
```

Then `make lint test` for the checks, and `make inspect-demo` plus `make inspect` for the
Pipeline Inspector on http://localhost:8090/inspect/.

## Pipelines

| Project | Pipeline | Source | How it runs | Guide |
|---|---|---|---|---|
| P1 | `e1_p1_core_banking` | Berka replay in `src` (8 entities) | `engine run`; DAGs `e1_berka_daily`, `e1_gold_daily` | [P1 core-banking batch](docs/guide/pipelines/p1-core-banking-batch.md) |
| P2 | `e1_p2_cfpb`, `e1_p2_fdic`, `e1_p2_dld`, ECB rates | CFPB, FDIC, DLD, ECB | `engine pipeline entity` / `engine fx`; DAGs `e1_cfpb_daily`, `e1_fdic_weekly`, `e1_dld_daily`, `e1_ecb_rates` | [P2 orchestration and API sources](docs/guide/pipelines/p2-orchestration-and-api-sources.md) |
| P3 | `e1_p3_daily` | Binance trade files | Databricks bundle `spark/e1_p3` | [P3 Databricks lakehouse](docs/guide/pipelines/p3-databricks-lakehouse.md) |
| P4 | CDC, outbox, prices, alerts | `src` via Debezium, Coinbase | `docker-compose.stream.yml`, Spark streaming | [P4 streaming and CDC](docs/guide/pipelines/p4-streaming-and-cdc.md) |
| P5 | `e1_p5_gleif`, `e1_p5_counterparty_match` | GLEIF, plus silver CFPB, FDIC, DLD | `e1.p5.gleif`, `engine match run` | [P5 counterparty golden records](docs/guide/pipelines/p5-counterparty-golden-records.md) |
| P6 | Governance and serving | Gold | Terraform, bundle `spark/e1_p6`, gold API, Power BI | [P6 governance and serving](docs/guide/pipelines/p6-governance-and-serving.md) |

How the pipelines connect: [docs/guide/pipelines/README.md](docs/guide/pipelines/README.md).

## Documentation

| Guide | What it covers |
|---|---|
| [Getting started](docs/guide/getting-started.md) | Install, run P1 locally, open the inspector, run the tests |
| [Architecture](docs/guide/architecture.md) | Components, layers, run lifecycle, orchestration, lakehouse, streaming |
| [Pipelines](docs/guide/pipelines/README.md) | One guide per project, P1 to P6 |
| [Operations manual](docs/guide/operations-manual.md) | Daily operation, monitoring, retries and resume, quarantine, backfills, drift, recovery |
| [Pipeline Inspector user guide](docs/guide/inspector-user-guide.md) | Every screen, settings, PII masking, demo database, Docker |
| [Assist user guide](docs/guide/assist-user-guide.md) | Ask the pipelines questions: cited, timestamped answers from raw rows, analytics marts and the docs |
| [CLI reference](docs/guide/cli-reference.md) | Every `engine` and `de-inspect` command, `python -m` tools, Makefile targets, exit codes |
| [Configuration reference](docs/guide/configuration-reference.md) | `pipeline.yaml`, contracts, quality profiles, DAG specs, bundles, Terraform, environment variables |
| [Control schema reference](docs/guide/control-schema-reference.md) | Every `ctl`, quarantine and `gov` table and column, return codes, step names |
| [Developer guide](docs/guide/developer-guide.md) | Adding pipelines, entities, rules, migrations, DAGs, gold tables; tests and CI |
| [Troubleshooting](docs/guide/troubleshooting.md) | Symptom, cause, fix |
| [Glossary](docs/guide/glossary.md) | Terms used across the docs |
| [Known issues](docs/guide/known-issues.md) | Problems found while writing the guides, with where to fix them |

Also: [Epic 1 data dictionary](docs/e1/data_dictionary.md),
runbooks for [backfills](docs/e1/runbooks/backfill.md) and
[release and rollback](docs/e1/runbooks/release_and_rollback.md),
the [inspector API spec](docs/inspector/SPEC.md), and the area READMEs:
[airflow](airflow/README.md), [streaming](streaming/README.md), [infra](infra/README.md),
[spark/e1_p3](spark/e1_p3/README.md), [spark/e1_p6](spark/e1_p6/README.md),
[bi/e1](bi/e1/README.md), [data](data/README.md).

## Conventions

- Secrets live in `.env` (never committed); start from `.env.example`.
- Work lands through pull requests into `epic/e1`; specs live in `specs/E1-uae-bank/`.
- Database tests use a temporary Postgres cluster locally, or `E1_TEST_DSN` in CI.
- Pipelines are idempotent: re-running a load never duplicates rows.
- Generated files (catalog SQL, contracts, governance SQL, data dictionary) come from
  `e1/catalog/columns.py`; regenerate them, never edit them by hand.
