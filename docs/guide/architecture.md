# Architecture

This page explains how the repository fits together: the data sources, the shared pipeline
engine (`de_core`), the Epic 1 code (`e1`) that uses it, the database layers every pipeline writes
(bronze, silver, gold, quarantine, `ctl`), the run lifecycle, orchestration with Airflow, the
Databricks lakehouse, the streaming platform and the read-only tools on top (Pipeline Inspector,
gold API, Power BI). Each part is described by what it is, where it lives, what it reads and
writes, and where to read more. Words in bold the first time are defined in the
[glossary](glossary.md).

## Contents

- [The big picture](#the-big-picture)
- [Component map](#component-map)
- [Database layers (schemas)](#database-layers-schemas)
- [de_core: the pipeline engine](#de_core-the-pipeline-engine)
- [The run lifecycle (engine run)](#the-run-lifecycle-engine-run)
- [API and file pipelines (engine pipeline entity)](#api-and-file-pipelines-engine-pipeline-entity)
- [Return codes and how they flow](#return-codes-and-how-they-flow)
- [Orchestration: the Airflow DAG factory](#orchestration-the-airflow-dag-factory)
- [e1: the Epic 1 packages](#e1-the-epic-1-packages)
- [Lakehouse: Databricks and Terraform](#lakehouse-databricks-and-terraform)
- [Streaming (P4)](#streaming-p4)
- [Read-only consumers](#read-only-consumers)
- [Design rules](#design-rules)
- [What is not built yet](#what-is-not-built-yet)

## The big picture

Epic 1 is a data platform for a fictional UAE bank built from public banking data. Six
projects (P1-P6) share one engine and one warehouse database.

```mermaid
flowchart LR
  subgraph Sources
    BERKA[Berka bank files<br/>accounts, transactions, loans]
    ECB[ECB reference rates]
    CFPB[CFPB complaints API + CSV]
    FDIC[FDIC BankFind API]
    DLD[DLD files / Dubai Pulse]
    GLEIF[GLEIF golden copy]
    BIN[Binance trade files]
    CB[Coinbase trades websocket]
  end

  subgraph WH[Postgres warehouse e1bank]
    BR[bronze] --> SV[silver] --> GD[gold]
    BR -.-> QU[quarantine]
    CTL[ctl: runs, steps, watermarks]
  end

  BERKA -->|engine replay| SRC[(src schema)]
  SRC -->|engine run P1| BR
  ECB -->|engine fx / e1_ecb_rates| SV
  CFPB -->|engine pipeline entity| BR
  FDIC -->|engine pipeline entity| BR
  DLD -->|landing folder| BR
  GLEIF -->|e1.p5.gleif| BR
  SV -->|engine match P5| SV

  SRC -->|Debezium CDC + outbox| K[Kafka]
  CB --> K
  K -->|Spark Structured Streaming| SS[(silver_stream / ctl)]
  BIN -->|Databricks bundle P3| UC[(Unity Catalog)]
  GD -->|e1.catalog.export + P6 bundle| UC

  GD --> API[Gold API]
  GD --> INS[Pipeline Inspector]
  CTL --> INS
  UC --> PBI[Power BI]
  AF[Airflow 3 DAGs] -.schedules.-> BR
```

| Project | Short name | What it builds | Guide |
|---|---|---|---|
| P1 | Core-banking batch | Berka replay to bronze, silver and a star schema in gold | [p1-core-banking-batch.md](pipelines/p1-core-banking-batch.md) |
| P2 | Orchestration and API sources | Airflow DAG factory; CFPB, FDIC, DLD and ECB pipelines | [p2-orchestration-and-api-sources.md](pipelines/p2-orchestration-and-api-sources.md) |
| P3 | Databricks lakehouse | Binance trade files to Delta bronze, silver, gold | [p3-databricks-lakehouse.md](pipelines/p3-databricks-lakehouse.md) |
| P4 | Streaming and CDC | Debezium CDC, outbox events, Coinbase prices, Kafka, Spark streaming, RabbitMQ alerts | [p4-streaming-and-cdc.md](pipelines/p4-streaming-and-cdc.md) |
| P5 | Counterparty golden records | GLEIF loads, name matching, review queue, SCD Type 2 golden records | [p5-counterparty-golden-records.md](pipelines/p5-counterparty-golden-records.md) |
| P6 | Governance and serving | Terraform and Unity Catalog, masking, contracts, recovery, gold API, Power BI | [p6-governance-and-serving.md](pipelines/p6-governance-and-serving.md) |

## Component map

| Component | Where | Technology | What it does | Reference |
|---|---|---|---|---|
| Pipeline engine | `de_core/` | Python 3.11+, psycopg 3, pydantic | Config-driven extract, validate, transform, MERGE, run lifecycle | [below](#de_core-the-pipeline-engine) |
| `engine` CLI | `de_core/cli.py` | Typer | Every pipeline command | [CLI reference](cli-reference.md) |
| Epic 1 code | `e1/` | Python | Replay, FX, gold builds, task callables, matching, catalog, governance, serving | [below](#e1-the-epic-1-packages) |
| Pipeline configs | `specs/E1-uae-bank/` | YAML | `pipeline.yaml`, `contract.yaml`, `quality.yaml`, `code_map.yaml` | [Configuration reference](configuration-reference.md) |
| SQL | `sql/e1/`, `sql/gold/` | Postgres SQL | Gold DDL and refresh files, P5 tables and views | [Developer guide](developer-guide.md) |
| Migrations | `migrations/`, `alembic.ini` | Alembic | Schemas, `ctl` control tables, Berka `src`, outbox | [Control schema reference](control-schema-reference.md) |
| Airflow | `airflow/`, `docker-compose.airflow.yml` | Airflow 3, LocalExecutor, Marquez | DAGs built from YAML; lineage | [P2 guide](pipelines/p2-orchestration-and-api-sources.md) |
| Streaming | `streaming/`, `docker-compose.stream.yml` | Kafka (KRaft), Schema Registry, Debezium, RabbitMQ, Spark | CDC and event streams | [P4 guide](pipelines/p4-streaming-and-cdc.md) |
| Databricks bundles | `spark/e1_p3/`, `spark/e1_p6/` | Databricks Asset Bundles, Delta | Lakehouse jobs, governance, recovery | [P3](pipelines/p3-databricks-lakehouse.md), [P6](pipelines/p6-governance-and-serving.md) guides |
| Infrastructure | `infra/terraform/` | Terraform (azurerm, azuread, databricks) | Azure lake, Key Vault, workspace, Unity Catalog | [infra/README.md](../../infra/README.md) |
| Data contracts | `contracts/e1/` | ODCS YAML | One contract per gold table, generated | [P6 guide](pipelines/p6-governance-and-serving.md) |
| Pipeline Inspector | `de_core/inspect/`, `inspector/` | FastAPI, React + Vite | Read-only views of runs, entities, quarantine | [Inspector user guide](inspector-user-guide.md) |
| Gold API | `e1/serving/api/` | FastAPI | Read-only gold with role masking and region scope | [P6 guide](pipelines/p6-governance-and-serving.md) |
| Power BI model | `bi/e1/README.md` | Documentation as code | Semantic model over gold in Unity Catalog | [P6 guide](pipelines/p6-governance-and-serving.md) |
| Tests | `tests/` | pytest | Unit, database and Spark tests mirroring the folders | [Developer guide](developer-guide.md) |
| CI | `.github/workflows/` | GitHub Actions | `ci`, `airflow`, `contracts`, `spark`, `stream`, `terraform`, `terraform-drift` | [Developer guide](developer-guide.md) |

## Database layers (schemas)

The local warehouse is one Postgres 16 database (`e1bank`). Migration `0001` creates the schemas
`src`, `bronze`, `silver`, `gold`, `quarantine`, `ctl` and `stage`; `0002` adds `replay`.

```mermaid
flowchart LR
  SRC[src<br/>live source tables] -->|extract| BRONZE[bronze<br/>raw copy + audit columns]
  BRONZE -->|validate| STAGE[stage<br/>working tables]
  STAGE -->|failing rows| QUAR[quarantine<br/>rejected rows + rule + reason]
  STAGE -->|transform, dedup, MERGE| SILVER[silver<br/>clean, typed, one row per key]
  SILVER -->|gold steps / build SQL| GOLD[gold<br/>dimensions, facts, aggregates]
  QUAR -->|engine reprocess| STAGE
  CTL[ctl<br/>pipeline, run, step_log, watermark, ...]
```

| Schema | What it holds | Written by | Read by |
|---|---|---|---|
| `src` | The "core banking system": Berka tables (`district`, `account`, `client`, `disposition`, `standing_order`, `transaction`, `loan`, `card`), `replay_clock`, `outbox`, `debezium_heartbeat` | `engine replay` | P1 extract, Debezium (P4) |
| `replay` | Staged Berka files waiting to be replayed day by day | `engine replay init` | `engine replay advance` |
| `bronze` | Immutable copy of what was read, one table per entity (`bronze.berka__trans`, `bronze.cfpb__complaint`, ...), plus `_run_id`, `_ingested_at`, `_source_ref`, `_row_hash`, `_src_updated_at`. API/file rows keep the raw record in a `payload` column | extract step | validate, silver, rebuilds |
| `stage` | Working tables for one batch, and the `stage.try_*` cast helpers | validate, silver | the same steps |
| `quarantine` | Rows that failed a rule, with `rule_id`, `reason`, `failed_rules`, `status` (`open`, `resolved`, `discarded`) | validate, silver | `engine reprocess`, inspector |
| `silver` | Clean, typed, deduplicated tables, one row per key, with soft-delete flags; also `silver.code_map`, `silver.fx_rate_daily`, P5 match tables | silver MERGE, `fx bootstrap`, `match run` | gold builds, matching, export |
| `gold` | Star schema: `dim_date`, `dim_district`, `dim_client`, `dim_account`, `fact_transaction`, `fact_account_balance_daily`, `fact_loan`, `agg_account_month`; P2 tables such as `fact_complaint`, `agg_complaint_month`, `bank_quarter` | gold steps and build files | gold API, inspector, export to Unity Catalog |
| `ctl` | Control and audit: `pipeline`, `pipeline_entity`, `column_map`, `quality_rule`, `run`, `step_log`, `watermark`, `reconciliation`, `observation`, `api_extract`, `schema_snapshot`, plus tables created on first use (`backfill`, `backfill_interval`, `landing_file`, `replay_interval`, P5 `match_review`, `match_decision`, `counterparty_event`, P4 stream tables) | every command | inspector, operators |

Every column of the `ctl` tables is in the [control schema reference](control-schema-reference.md).

## de_core: the pipeline engine

`de_core` is domain-free: it knows no table or column names. It reads everything from a
`pipeline.yaml` (version 2). Its packages:

| Package | What it does |
|---|---|
| `de_core.config` | Typed models for `pipeline.yaml`, loading with `${ENV}` substitution and hashing, `config apply` into `ctl` |
| `de_core.metadata` | Reads source columns and keys from the catalog, discovers tables (include/exclude globs), compares schemas |
| `de_core.sqlgen` | SQL composed with `psycopg.sql` from metadata: silver DDL, MERGE, row hashes |
| `de_core.extract` | Source adapters: Postgres (keyset paging in one snapshot), HTTP JSON (auth, pagination, date slicing, rate limits), CSV/ZIP files, landing |
| `de_core.load` | Immutable bronze tables and the extract run (`engine extract`) |
| `de_core.validate` | Quality profile models, set-based SQL checks, quarantine, reprocess (`engine validate`, `engine reprocess`) |
| `de_core.transform` | Column transforms compiled to SQL, and `silver.code_map` |
| `de_core.silver` | Bronze to silver: transforms, target rules, dedup, MERGE; key reconciliation; schema drift |
| `de_core.engine` | The run lifecycle (`engine run`), the advisory run lock, gold-step registry, backfills |
| `de_core.pipeline` | API and file pipelines: payload transforms, table creation, gold SQL files |
| `de_core.observe` | Structured logging and run observations (freshness, volume, null rate, distribution) |
| `de_core.errors` | Exception classes, error classes (transient, permanent, data, config), return codes, retries |
| `de_core.state` | Alembic migrations (`engine db`) |
| `de_core.runtime` | Run context in `contextvars`, so logs and state writes know the current run |
| `de_core.inspect` | The Pipeline Inspector API and demo builder (`de-inspect`) |

Epic code plugs in at two points: a **gold step** registered per pipeline id
(`de_core.engine.steps.register_gold_step`, P1 does this in `e1/p1/engine_steps.py`), and
**task callables** that call de_core functions (`e1/p2/*.py`).

## The run lifecycle (engine run)

`engine run <pipeline.yaml>` (`de_core.engine.run.run_pipeline`) is one complete, idempotent run.

```mermaid
sequenceDiagram
  participant CLI as engine run
  participant Lock as advisory lock
  participant CTL as ctl
  participant SRC as source (src)
  participant WH as warehouse
  CLI->>Lock: 1. pg_try_advisory_lock(pipeline id)
  alt lock held by another run
    CLI->>CTL: record skipped run, code 2
  else lock acquired
    CLI->>CTL: apply config, open ctl.run (or resume last failed run)
    CLI->>SRC: 2. compare columns with contract.yaml
    CLI->>SRC: 3. read changes after watermark - overlap (one snapshot)
    CLI->>WH: write bronze, COMMIT
    Note over CLI,WH: one transaction for steps 4-7
    CLI->>WH: 4. validate (quarantine failing rows)
    CLI->>WH: 5. transform, dedup, MERGE into silver
    CLI->>WH: 6. gold step (P1: dims then facts)
    CLI->>CTL: 7. move watermark (only if every code is 0, 1 or 2)
    CLI->>WH: COMMIT
    CLI->>CTL: 8. close run, record observations
  end
```

| Feature | How it works |
|---|---|
| **Lock** | A session-level advisory lock keyed on `hashtextextended('de_core.pipeline:<id>', 0)`, held on its own connection. `engine gold dims\|facts` and the P2 gold callables take the same lock, so they never overlap with a run. It is released when the process dies |
| **Idempotency** | Bronze is append-only per run; silver is a MERGE where the newer `_src_updated_at` wins; gold steps upsert. Re-running a window changes nothing |
| **All-or-nothing** | Steps 4-7 share one transaction: a failure rolls back silver, gold and the watermark together, so the next run re-reads the same window |
| **Resume** | A run that failed after bronze landed is resumed by the next `engine run`: same run id, steps 4-8 again, `params.attempts` + 1 (`--no-resume` starts fresh) |
| **Retries** | Steps 3 and 4-7 retry transient errors (connection drops, serialization failures) with exponential backoff; counts go to `params.retries` |
| **Backfill** | `--from/--to` reads `(from, to]` on the watermark column and never moves the watermark |
| **Rebuild** | `--rebuild-layer gold` rebuilds gold from silver; `silver` replays every bronze run through silver, then gold |
| **Audit** | Every step writes `ctl.step_log` (step number, name, entity, return code, rows); each quality rule writes a `rule:<id>` row |

A real P1 run writes step-log rows like these (fixture bank, run 4):

```text
1|lock||0|
2|schema_drift||0|
3|extract_bronze|transaction|0|9
...
21|rule:e1_p1_core_banking.T07|transaction||6
28|rule:e1_p1_core_banking.R01@transaction|transaction||0
29|validate|transaction|0|9
```

The single-step commands (`engine extract`, `validate`, `silver`, `reprocess`,
`reconcile-keys`, `drift-check`) run parts of this lifecycle for debugging and repair; see the
[operations manual](operations-manual.md).

## API and file pipelines (engine pipeline entity)

HTTP and file sources (CFPB, FDIC, DLD, GLEIF) use a shorter flow in
`de_core.pipeline.api_pipeline`. One call handles one entity and one interval.

```mermaid
flowchart LR
  A[config apply + tables ensure] --> B{mode}
  B -->|api| C[HTTP: auth, pages, date slices, rate limit]
  B -->|bulk / file| D[CSV or ZIP: headers snake_cased, field_map]
  C --> E[bronze: payload jsonb + audit]
  D --> E
  E --> F[typed stage: transforms, stage.try_* casts]
  F -->|checks, not-null, references fail| Q[quarantine]
  F -->|dedup_order| G[MERGE into silver]
  G --> H[return code 0-3]
  H -->|engine pipeline gold| I[gold build SQL since last gold run]
```

- Every request and file is recorded in `ctl.api_extract`; source field sets are snapshotted in
  `ctl.schema_snapshot` so new or missing fields show up.
- Return code 3 means the quarantined share passed the threshold: silver is still loaded, but
  the caller skips gold.
- `engine pipeline gold` runs each `gold[].build` file with `%(since_run_id)s`, only when silver
  has rows from a newer run (otherwise code 2).

## Return codes and how they flow

Every step reports a return code (`de_core.errors.ReturnCode`): 0 success, 1 success with
quarantine, 2 no new data, 3 quality threshold breached, 4 failure. A run's code is the most
severe step code; a run where every step had no new data stays 2.

```mermaid
stateDiagram-v2
  [*] --> running: ctl.run opened
  running --> skipped: lock held (code 2)
  running --> succeeded: codes 0, 1, 2
  running --> failed: code 3 (gold not written) or code 4 / exception
  failed --> running: next engine run resumes (attempt + 1)
  succeeded --> [*]
  skipped --> [*]
```

`ctl.run.status` is `succeeded` for codes 0-2 and `failed` for 3 and 4; in both failed cases
the watermark does not move, and an incremental run that had landed bronze is resumed by the
next `engine run`.

In Airflow, a callable that returns 4 raises (`e1.orchestration.registry.invoke`), so the task
retries. A task with `short_circuit_on_return_code: [3]` gets a quality-gate task that skips
everything downstream and sends an alert. Exit codes of the CLI are listed in the
[CLI reference](cli-reference.md#exit-codes).

## Orchestration: the Airflow DAG factory

Airflow 3 (LocalExecutor) runs in Docker (`docker-compose.airflow.yml`) with Marquez for
lineage. DAGs are not written in Python: each YAML file in `airflow/config/dags/` becomes one DAG.

```mermaid
flowchart LR
  Y[airflow/config/dags/*.yaml] --> S[e1.orchestration.dag_spec<br/>validate: cycles, cron, timezone]
  S --> F[airflow/dags/factory.py<br/>e1.orchestration.airflow_factory]
  F --> D[Airflow DAG]
  D -->|PythonOperator| R[registry.invoke dotted.callable]
  R --> C[e1.p2.cfpb.load_complaints ...]
  C --> E[de_core functions]
  D -->|code in short_circuit list| G[quality gate: skip downstream + alert]
  D --> P[publish_assets: Asset outlets]
  P -->|schedule_assets| D2[e1_gold_daily]
```

| Piece | What it does |
|---|---|
| `DagSpec` | Pure-Python model, so main CI validates every DAG without Airflow |
| Data-interval timetable | Cron schedules use `CronDataIntervalTimetable`, so each run (and backfill) is bound to its interval; callables get `{{ data_interval_start }}` and `{{ data_interval_end }}` |
| Assets | `publishes` adds a `publish_assets` task; `e1_gold_daily` runs when `e1/silver/berka` and `e1/silver/fx_rate_daily` update |
| Pools | `airflow/config/pools.json` caps parallel calls per external API |
| Alerts | `on_failure` hooks (`log`, `alert`, `ctl_run_failed`), quality-gate and deadline alerts; `alert` posts to `E1_ALERT_WEBHOOK` |
| Lineage | The OpenLineage provider sends task inlets and outlets to Marquez (namespace `e1_bank`) |

The DAG list and every YAML key are in the
[configuration reference](configuration-reference.md#dag-spec-yaml-airflow).

## e1: the Epic 1 packages

| Package | What it holds |
|---|---|
| `e1.replay` | Parses the PKDD'99 Berka files, shifts dates by 28 years, replays `src` day by day; writes outbox events |
| `e1.p1` | ECB-to-AED FX (`fx`, `ecb_synth`), gold dimensions and facts, the gold step for `engine run`, `engine fx` and `engine gold` commands |
| `e1.p2` | Task callables for the DAGs: `berka`, `ecb`, `cfpb`, `fdic` (+ offline `fdic_replay`), `dld` (+ `dld_landing`), `gold` |
| `e1.p3` | Binance landing, bronze, silver, gold, maintenance and performance checks, run on Databricks |
| `e1.p5` | GLEIF loads, the matching steps (standardise, block, score, cluster, survivorship, SCD Type 2), review workflow, `engine match` |
| `e1.orchestration` | DAG spec models, the Airflow factory, callable registry, alerts, placeholders |
| `e1.catalog` | `columns.py`: every silver and gold table described once; generators for SQL comments and the data dictionary; Parquet export |
| `e1.contracts` | ODCS contracts generated from the catalog; compatibility check against the base branch; policy check |
| `e1.governance` | Unity Catalog masks and row filters (generated SQL), PII scan, salt rotation, access review |
| `e1.recovery` | Nightly deep-clone backups, retention purges, restore drills (Databricks) |
| `e1.serving` | Gold API (FastAPI), Python masks mirroring Unity Catalog, `agg_customer_segment` SQL |

## Lakehouse: Databricks and Terraform

```mermaid
flowchart LR
  TF[infra/terraform] --> AZ[Azure: resource group, ADLS Gen2, Key Vault, budget]
  TF --> DBX[Databricks workspace + Unity Catalog<br/>e1_bank_dev / e1_bank_prod]
  PG[(local gold + silver)] -->|python -m e1.catalog.export| PQ[Parquet in ADLS landing]
  PQ -->|e1_p6_load_delta| DBX
  DBX -->|apply_governance| GOV[masks, row filters, tags, gov tables]
  DBX -->|backup / retention / restore drill jobs| REC[backup schema, gov logs]
  BIN[data.binance.vision] -->|e1_p3_daily| DBX
```

- Terraform creates one environment per `env` (`dev`, `prod`): lake containers (landing, bronze,
  silver, gold, backup, catalog), Key Vault, workspace, access connector, external locations,
  account groups (`data_engineers`, `analysts`, `analysts_<region>`, `auditors`), the catalog,
  its schemas and grants.
- The P3 bundle (`spark/e1_p3/databricks.yml`) runs the Binance trade pipeline on Delta.
- The P6 bundle (`spark/e1_p6/databricks.yml`) loads exported Postgres silver and gold into
  Unity Catalog, applies governance, and runs backups, retention and restore drills.

Variables are in the [configuration reference](configuration-reference.md#databricks-bundles).

## Streaming (P4)

```mermaid
flowchart LR
  SRC[(src tables + outbox)] -->|Debezium Postgres connector| K[Kafka KRaft]
  COIN[Coinbase websocket] -->|streaming.coinbase.producer| K
  SR[Schema Registry, Avro, BACKWARD] --- K
  K -->|cdc_to_silver| SS[(silver_stream Delta)]
  K -->|price_minute| PM[(minute bars)]
  K -->|balance_and_alerts| AL[alerts]
  AL -->|RabbitMQ exchange alerts| Q[alerts.notify / alerts.dead]
  K -->|bad records| DLQ[e1bank.dlq]
```

The stack runs in `docker-compose.stream.yml` next to the base Postgres (which runs with
`wal_level=logical`). Operations (slot guard, consumer lag, reconciliation, drills) are in
`streaming/ops/`. See the [P4 guide](pipelines/p4-streaming-and-cdc.md).

## Read-only consumers

| Consumer | Reads | Notes |
|---|---|---|
| Pipeline Inspector (`de-inspect serve`, port 8090) | `ctl`, bronze, silver, quarantine, gold; `specs/` and `airflow/config/dags/` from disk | Every query in a read-only transaction with a 10 s timeout; PII masked unless `INSPECT_SHOW_PII=true`. [Inspector user guide](inspector-user-guide.md) |
| Gold API (`uvicorn --factory e1.serving.api.app:create_app`) | gold | Bearer tokens map to roles (`data_engineer`, `analyst` with regions, `auditor`); masks mirror Unity Catalog |
| Power BI | Unity Catalog gold through a SQL warehouse | Model documented in `bi/e1/README.md` |

## Design rules

These rules hold across the code base; keep them when you extend it (see the
[developer guide](developer-guide.md)).

1. **Configuration, not code.** Tables, columns, transforms, rules and schedules live in YAML.
   Adding a source means adding a YAML file and, for Airflow, a task callable.
2. **Idempotent everywhere.** Re-running any load must not duplicate rows (MERGE on keys, newer
   change wins, checksum-tracked files, replay intervals recorded in `ctl.replay_interval`).
3. **Bronze is immutable.** It is committed before validation, so a failed run can resume and
   any layer can be rebuilt from it.
4. **One transaction for silver, gold and the watermark.**
5. **Every row is accounted for.** Rows are loaded, quarantined with a rule and reason, or
   counted by a warn rule; `ctl.reconciliation` compares counts and totals.
6. **One source for catalog metadata.** `e1/catalog/columns.py` generates SQL comments, the
   data dictionary, contracts and governance SQL; CI fails when a generated file is stale.
7. **Secrets from the environment.** `${ENV}` in YAML, `.env` for Compose, Key Vault in Azure.

## What is not built yet

| Item | State |
|---|---|
| `alerts:` in `pipeline.yaml` | Accepted, not read by any code |
| `ctl_run_failed` Airflow hook | Only logs |
| Airflow DAGs for P5 (GLEIF loads, matching) | Not built yet; run `engine match run` and `e1.p5.gleif` by hand |
| `cdc` load type in `pipeline.yaml` | Accepted but treated like `full` by the extractor; P4 streams CDC outside the batch engine |
| `sql/ddl`, `sql/procs`, `sql/queries` | Empty placeholders (`.gitkeep`) |
