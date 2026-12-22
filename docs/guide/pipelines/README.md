# Pipelines

Epic 1 builds a data platform for a UAE bank out of six pipeline lines, P1 to P6. Each line
has its own guide in this folder. This page lists them, shows how they feed each other, and
explains the few ideas every line shares (layers, the `ctl` control tables and return codes
0 to 4). Read it first, then open the guide of the line you are working on. For the whole
platform picture see [architecture](../architecture.md); to set up a machine see
[getting started](../getting-started.md).

## The six lines

| Line | Guide | In one line | Main sources | Runs on |
| --- | --- | --- | --- | --- |
| P1 | [Core-banking batch](p1-core-banking-batch.md) | Berka bank replayed into Postgres `src`, loaded by `engine run` to bronze, silver and a gold star schema in CZK and AED | Berka (PKDD'99), ECB rates | Postgres, `engine` CLI, Airflow |
| P2 | [Orchestration and API sources](p2-orchestration-and-api-sources.md) | Airflow 3 DAG factory (YAML to DAG, quality gates, assets) and the CFPB, FDIC, DLD and ECB loads | CFPB, FDIC, DLD, ECB | Airflow, Postgres |
| P3 | [Databricks lakehouse](p3-databricks-lakehouse.md) | Binance trade files, checksum-verified, Auto Loader to Delta, minute bars and daily stats in gold | Binance public data | Databricks (bundle) |
| P4 | [Streaming and CDC](p4-streaming-and-cdc.md) | Debezium CDC and a transactional outbox to Kafka; Spark streams for silver, live balances and alerts, and price bars | `src` via Debezium, Coinbase websocket | Kafka, Connect, RabbitMQ, Spark |
| P5 | [Counterparty golden records](p5-counterparty-golden-records.md) | GLEIF load, name matching, reviewer queue, stable counterparty ids and SCD Type 2 golden records | GLEIF, plus P2 silver | Postgres, `engine match` |
| P6 | [Governance and serving](p6-governance-and-serving.md) | Single-source catalog, ODCS contracts, Unity Catalog masks and row filters, backups and restore drills, the gold API and the Power BI model | P1 silver and gold | Terraform, Databricks, FastAPI, Power BI |

## How they connect

```mermaid
flowchart LR
    berka["Berka files"] --> rep["replay → src"]
    rep -->|"P1 engine run"| p1s["P1 silver"]
    ecb["ECB"] -->|"P2 e1_ecb_rates"| fx["silver.fx_rate_daily"]
    p1s --> p1g["P1 gold star"]
    fx --> p1g
    rep -->|"P4 Debezium CDC + outbox"| kafka["Kafka topics"]
    kafka --> p4["P4 silver_stream,<br/>live balances, alerts"]
    fx -.->|CZK→AED| p4
    cfpb["CFPB"] & fdic["FDIC"] & dld["DLD"] -->|"P2 DAGs"| p2s["P2 silver + gold"]
    gleif["GLEIF"] -->|P5 load| p5in["silver.lei_*"]
    p2s & p5in --> p5["P5 matching →<br/>gold.dim_counterparty"]
    p5 -->|"counterparty_sk"| p2s
    p1s & p1g -->|"P6 export"| uc["Unity Catalog<br/>(masks, row filters)"]
    fx -->|"P6 export"| p3fx["UC silver.fx_rate_daily"]
    binance["Binance"] -->|P3 bundle| p3["P3 Delta tables"]
    p3fx --> p3
    uc --> pbi["Power BI"]
    p1g --> api["Gold API"]
```

- **P1 is the base.** Its `src` schema feeds P1 batch and P4 streaming. Its
  `silver.fx_rate_daily` (kept current by P2's ECB DAG) gives AED rates to P1 gold, P3 gold
  (through the P6 export) and P4 alerts.
- **P2 schedules P1** (`e1_berka_daily`, `e1_gold_daily`) as well as its own sources.
- **P5 reads P2 silver** (CFPB companies, FDIC banks, DLD developers and offices) plus GLEIF,
  and writes `counterparty_sk` back into `gold.fact_complaint`.
- **P6 governs and serves P1 data**: the catalog, contracts, masks and backups cover the 18
  P1 silver and gold tables.

## Ideas every line shares

| Idea | What it means here | More |
| --- | --- | --- |
| Layers | `src` or landing → `bronze` (raw, append-only, audit columns) → `silver` (typed, checked, one row per key) → `gold` (dimensions, facts, aggregates). Failing rows go to `quarantine` | [Architecture](../architecture.md) |
| Audit columns | `_run_id`, `_ingested_at`, `_source_ref`, `_row_hash`, and in silver `_src_updated_at`, `is_deleted` | [Data dictionary](../../e1/data_dictionary.md) |
| `ctl` tables | `ctl.run` (one row per run), `ctl.step_log` (every step), `ctl.reconciliation`, `ctl.observation`, `ctl.watermark`, plus per-line tables | [Control schema reference](../control-schema-reference.md) |
| Return codes | 0 success, 1 success with quarantined rows, 2 no new data or skipped, 3 quality threshold breached (downstream steps skipped), 4 failure | [Control schema reference](../control-schema-reference.md) |
| Idempotency | Every load uses MERGE, `replaceWhere`, upserts or checksums, so a rerun writes the same rows | each guide |
| Locks | One run at a time per pipeline (Postgres advisory lock; a second run gets code 2) | [Operations manual](../operations-manual.md) |
| Config | `pipeline.yaml` v2, `contract.yaml`, `quality.yaml`, DAG YAML, bundle variables | [Configuration reference](../configuration-reference.md) |
| Commands | `engine ...`, `de-inspect ...`, `python -m ...` | [CLI reference](../cli-reference.md) |

## What was run while writing these guides

Every command quoted with output in these guides was run in this repository against a scratch
Postgres 16 database. Parts that need cloud accounts, Docker or network access were not run;
each guide marks them.

| Line | Run here | Not run here |
| --- | --- | --- |
| P1 | Full `engine` sequence on the fixture bank: replay, FX bootstrap, runs, resume, quarantine and reprocess, gold, reconcile-keys | Full Berka data (slow tests), Airflow |
| P2 | DLD from fixture files, FDIC from recorded responses, DAG YAML validation | CFPB and ECB live APIs, Dubai Pulse API, Airflow stack |
| P3 | Pure-Python planner and rules (75 tests) | Spark and Delta tests (Maven blocked), Databricks |
| P4 | Outbox rows from the replay, outbox prune, slot guard, latency check (127 tests) | Kafka, Connect, RabbitMQ, Spark jobs |
| P5 | GLEIF fixture load, `engine match run`, review list (110 tests) | Live GLEIF download |
| P6 | Generators `--check`, policy, segment view, the gold API with curl (138 tests) | Terraform, Databricks jobs, Power BI |

## Where to go next

- Running pipelines day to day, retries, backfills, quarantine: [operations manual](../operations-manual.md)
- Something failed: [troubleshooting](../troubleshooting.md)
- Adding an entity, a rule, a DAG or a gold table: [developer guide](../developer-guide.md)
- Browsing runs and rows: [Pipeline Inspector user guide](../inspector-user-guide.md)
- Words you do not know: [glossary](../glossary.md)
