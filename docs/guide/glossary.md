# Glossary

Plain definitions of the words used across this repository and its guides. Each entry says what
the thing is and, where it helps, where it lives in the code or the database. Terms are in
alphabetical order. Words in *italics* inside an entry have their own entry.

Related guides: [operations manual](operations-manual.md),
[control schema reference](control-schema-reference.md),
[troubleshooting](troubleshooting.md).

## A

**Advisory lock.** A named lock that Postgres holds for a session or a transaction without
locking any table row. The engine uses two kinds: the *pipeline lock* and the *MERGE lock*.

**Alembic.** The tool that applies database *migrations*. The scripts live in
`migrations/versions/`. Run it through `engine db upgrade` and `engine db downgrade`.

**API pipeline.** A pipeline whose source is an HTTP API or a downloaded file
(`source.type: http_json` or `file` in `pipeline.yaml`), for example CFPB, FDIC and DLD. It runs
through `engine pipeline entity` and `engine pipeline gold`, not `engine run`. Its bronze tables
keep each record as a `payload` JSON column.

**Asset.** An Airflow 3 name for a piece of data, such as `e1/silver/berka`. A DAG lists the
assets it `publishes`; another DAG can be scheduled on them (`schedule_assets`). `e1_gold_daily`
runs this way.

**Attempt.** One pass of a run through its steps. A *resumed* run keeps its run id and adds 1 to
`params.attempts` in `ctl.run`.

## B

**Backfill.** Loading a past period again. The repo has two kinds:

- an *engine backfill*: `engine run --from <ts> --to <ts>` reads the changes in that window
  instead of the stored *watermark*, and never moves the watermark;
- a *tracked backfill*: `engine backfill create` registers a date range for a DAG in
  `ctl.backfill`, one *interval* per day, and records how each interval ended.

**Band.** The range an *observation* is judged against (`expected_low` to `expected_high`). A
value outside it is a *breach*.

**Berka.** The public Czech bank dataset (accounts, clients, transactions, loans, cards,
standing orders, districts) that the replay turns into the `src` core-banking source.

**Breach.** An *observation* outside its *band* (`ctl.observation.breached = true`). A breach logs
a warning; it never fails a run.

**Bronze.** The first warehouse layer. Rows land here exactly as read, plus audit columns
(`_run_id`, `_ingested_at`, `_source_ref`, `_row_hash`, …). Bronze is append-only: a trigger
refuses UPDATE, DELETE and TRUNCATE.

## C

**CDC (change data capture).** Reading every insert, update and delete from the database log
instead of querying tables. P4 uses Debezium to stream `src` changes into Kafka.

**CFPB.** The US Consumer Financial Protection Bureau complaints API. Loaded by the
`e1_p2_cfpb` pipeline.

**Code map.** The `silver.code_map` table: source codes (Czech Berka codes such as `PRIJEM`) and
their English values. It is seeded from `code_map.yaml` next to the pipeline file and used by
the `code_map(<domain>)` transform.

**Column map.** The list of target columns of an *entity*, each built from one or more source
columns with an optional transform. Written in `pipeline.yaml`, stored in `ctl.column_map`.

**Config hash.** A SHA-256 of the pipeline configuration. Every run stores the hash it ran
with (`ctl.run.config_hash`), so you can see when a config change took effect.

**Contract.** Two things share this name. The *source contract* (`contract.yaml` next to the P1
`pipeline.yaml`) lists the source columns and types the engine expects; *schema drift* is
measured against it. The *data contracts* in `contracts/e1/*.odcs.yaml` describe the gold
tables for consumers and are checked in CI.

**Counterparty.** A bank, company or person on the other side of a deal. P5 matches the same
counterparty across CFPB, FDIC, DLD and GLEIF and gives it one `counterparty_id` (`CP` plus
8 digits).

**ctl.** The control schema. It holds pipeline metadata, run history, watermarks and checks.
See the [control schema reference](control-schema-reference.md).

## D

**DAG.** An Airflow workflow. Each DAG is written as YAML in `airflow/config/dags/` and turned
into an Airflow DAG by `airflow/dags/factory.py`.

**Data interval.** The time range one Airflow run covers (`data_interval_start` to
`data_interval_end`). Task callables receive it as `interval_start` and `interval_end`.

**Dead letter (DLQ).** A message a streaming job could not process, parked on a separate topic
(`e1bank.dlq`) so the stream keeps going. `streaming.spark.dlq_replay` can send it back.

**Deep clone.** A full copy of a Delta table. The P6 backup job makes one per gold table each
night (`gov.backup_log`).

**DLD.** Dubai Land Department open data: property transactions, projects and brokers. Loaded
by `e1_p2_dld`.

**DSN.** A database connection string, such as
`postgresql://e1bank:change-me@localhost:5432/e1bank`. Most commands read `E1BANK_DSN`.

## E

**ECB.** The European Central Bank. Its daily reference rates (USD and CZK against EUR) are
turned into daily AED rates in `silver.fx_rate_daily`.

**Engine.** The `de_core` package and its `engine` command. `engine run` is the full run
lifecycle for a Postgres-source pipeline (P1).

**Entity.** One source table or API resource inside a pipeline, with its bronze, silver and
quarantine tables, for example `transaction` in `e1_p1_core_banking`. Stored in
`ctl.pipeline_entity`.

## F

**FDIC.** The US Federal Deposit Insurance Corporation BankFind API: institutions, their history
and quarterly financials. Loaded by `e1_p2_fdic`.

**Fix rule.** A *quality rule* with `action: fix`. It corrects rows in place (for example sets a
blank value to null) instead of quarantining them.

**Freshness.** How old the newest data is. The engine records `freshness_s` per entity; the
Inspector compares the watermark age with `freshness_max` and calls the entity *stale* when it
is older.

## G

**GLEIF.** The Global Legal Entity Identifier Foundation. Its golden copy files give legal
names and parent links by LEI. Loaded by P5 (`ctl.gleif_load`).

**Gold.** The reporting layer: dimensions, facts and aggregates built from silver, for example
`gold.fact_transaction` and `gold.dim_account`.

**Gold step.** A function an epic registers for its pipeline id with `register_gold_step`. The
engine calls it after the silver MERGE, inside the same transaction. P1 registers one in
`e1/p1/engine_steps.py`.

**Golden record.** The single best version of a counterparty, built by P5 from all matched
source records (`gold.dim_counterparty`).

## I

**Idempotent.** Safe to run again: a second run with the same input leaves the same result.
Every load MERGEs on its natural key, so rerunning a day replaces it instead of duplicating it.

**Inferred member.** A dimension row created for a key that facts mention before the dimension
knows it (for example a transaction for an account not loaded yet). It is filled in when the
real row arrives. Set per column with `on_missing: inferred_member`.

**Inspector.** The read-only web app (`inspector/`) and API (`de_core/inspect/`) that show every
pipeline, run, entity, quarantine row and backfill. See the
[Inspector user guide](inspector-user-guide.md).

**Interval.** One day of a *tracked backfill*, one row in `ctl.backfill_interval`: midnight to
midnight in Asia/Dubai, stored in UTC.

## L

**LEI.** Legal Entity Identifier: a 20-character global id for a legal entity.

**Load type.** How an entity is read: `full` (every row each run), `watermark` (rows changed
since the last run) or `cdc`.

## M

**MERGE.** The SQL statement that inserts new keys and updates changed ones in one pass. Silver
and gold load through MERGE on the natural key.

**MERGE lock.** A transaction-scoped *advisory lock* per target table, keyed
`de_core.merge:<schema.table>` (`de_core/state/locks.py`). It stops two loads from building the
shared stage table and MERGEing into the same table at the same time.

**Migration.** A versioned database change in `migrations/versions/` (`0001` to `0004`). Tables
that a pipeline's YAML defines are not migrations: they are created by `engine tables ensure` or
by the run itself.

## N

**Natural key.** The business key of a row, such as `trans_id` or `complaint_id`.

## O

**Observation.** A metric the engine records after each run in `ctl.observation`:
`freshness_s`, `volume`, `null_rate:<column>`, `p50:<column>`, `p95:<column>`.

**Outbox.** The `src.outbox` table. The replay writes one business event per change in the same
transaction as the change; Debezium publishes it to Kafka.

**Overlap.** Extra time the engine reads before the stored watermark (`watermark.overlap`, 5
minutes for P1), so a row committed late is not missed. MERGE makes the repeat harmless.

## P

**PII.** Personally identifiable information. Columns marked `pii: true` in `pipeline.yaml`
(`ctl.column_map.is_pii`) are shown as `•••` by the Inspector and masked in Unity Catalog.

**Pipeline.** One configured flow from a source to gold, identified by `pipeline.id` (for example
`e1_p1_core_banking`). Defined by a `pipeline.yaml` under `specs/E1-uae-bank/`.

**Pipeline lock.** A session-level *advisory lock* per pipeline id, keyed
`de_core.pipeline:<pipeline_id>` (`de_core/engine/lock.py`). Only one `engine run` (or P1 gold
build) of a pipeline can hold it; a second one is recorded as *skipped* with return code 2.

**Pool (Airflow).** A limit on how many tasks can call one API at once (`airflow/config/pools.json`:
`cfpb_api` 2, `fdic_api` 2, `ecb_api` 1, `dubai_pulse_api` 1).

## Q

**Quality gate.** In a DAG, a task's `short_circuit_on_return_code` list. When the task returns one
of those codes (normally 3), the downstream tasks are skipped.

**Quality profile.** The `quality.yaml` file next to a pipeline. It lists *quality rules* by id
(for example `T02` "amount is zero or more").

**Quality rule.** A check on rows. It has a kind (`null`, `unique`, `range`, `allowed`, `regex`,
`reference`, `cross_column`, `cross_table`, `statistical`) and an action (`quarantine`, `warn`,
`fail`, `fix`). Stored in `ctl.quality_rule`.

**Quarantine.** The `quarantine` schema. A row that breaks a quarantine rule is moved there
(one table per entity, for example `quarantine.transaction`) with the rule id and a reason,
instead of reaching silver. Each quarantined row is `open`, `resolved` or `discarded`.

**Quarantine share.** Quarantined rows divided by the batch's rows. Above the entity's threshold
(1% for every E1 pipeline) the run returns code 3.

## R

**Rebuild.** `engine run --rebuild-layer gold` empties the gold facts and rebuilds them from
silver. `--rebuild-layer silver` empties the silver tables, replays every bronze run through
silver in order, then rebuilds gold. Neither extracts nor moves the watermark.

**Reconciliation.** Comparing row counts between layers. Stored in `ctl.reconciliation`, one row
per run, entity and layer, with `matches_source` saying whether the counts agree.

**Reprocess.** `engine reprocess`: re-check the open quarantine rows of one entity after a fix.
Rows that now pass become `resolved`; with `--discard`, rows that still fail become `discarded`.

**Replay.** `engine replay`: feeds the Berka dataset into `src` one day at a time, as if a real
bank were writing it. The current day is the *replay clock* (`src.replay_clock`).

**Resume.** When the last `engine run` of a pipeline failed after its bronze landed, the next
`engine run` continues that run (same run id, same bronze rows) instead of starting a new one.
`--no-resume` turns this off.

**Retry.** Trying a step again after a *transient error*. `engine run` makes up to 3 attempts (2 retries) at
the extract and at the transform transaction, with exponential backoff, and records the counts
in `params.retries`.

**Return code.** The number 0 to 4 every run and step reports: 0 success, 1 success with
quarantine, 2 no new data, 3 quality threshold breached, 4 failure. See the
[control schema reference](control-schema-reference.md#return-codes).

**RPO / RTO.** Recovery point objective (how much data you may lose: 24 hours) and recovery time
objective (how long a restore may take: 4 hours), checked by the monthly restore drill.

**Run.** One execution of a pipeline (or of one command on it), one row in `ctl.run` with a
`run_id`.

## S

**SCD Type 1 / Type 2.** Slowly changing dimension styles. Type 1 overwrites a changed attribute.
Type 2 keeps history: a changed attribute closes the old row (`valid_to`) and opens a new one.
P1 dimensions are Type 1; P5 counterparty dimensions are Type 2.

**Schema drift.** A source table whose columns differ from the *source contract*: a new column, a
dropped column or a changed type. The policy is in `schema_drift` in `pipeline.yaml`.

**Silver.** The cleaned layer: typed, renamed, deduplicated, one row per natural key, with
`_row_hash`, `_src_updated_at`, `_run_id` and `is_deleted`.

**Skipped run.** A run that found the pipeline lock taken. It is recorded with
`status = 'skipped'` and return code 2 and does nothing else.

**Soft delete.** Marking a row `is_deleted = true` instead of deleting it. `engine reconcile-keys`
does this for silver rows whose key has gone from the source (`delete_mode: soft`).

**Source filter.** A SQL condition on the source table (`source_filter`), such as P1's
`trans_date <= (SELECT replay_date FROM src.replay_clock)`.

**src.** The source schema: the replayed Berka bank. Not part of the warehouse layers.

**Stage.** The `stage` schema: unlogged work tables the engine rebuilds each run
(`stage.<entity>__src`, `stage.<entity>`, `stage.<entity>__keys`).

**Stale.** An entity whose watermark has not moved for longer than its `freshness_max`.

**Step.** One unit of a run, one row in `ctl.step_log` (for example `extract_bronze`,
`silver_merge`, `gold:010_dim_date`, `watermark`).

## T

**Threshold.** The largest *quarantine share* an entity accepts before the run returns code 3
(`quarantine.threshold`, 0.01 in every E1 pipeline).

**Transient error.** An error a retry may fix: a timeout, a dropped connection, HTTP 429 or 5xx,
a Postgres serialization failure or deadlock. Everything else is permanent and fails at once.

## U

**Unity Catalog.** Databricks' governance layer: catalogs `e1_bank_dev` and `e1_bank_prod`, with
column masks and row filters from P6.

**Unknown member.** A dimension row with key `-1` that facts point to when they have no match,
so a fact never carries a null key.

## W

**Watermark.** The highest change time an entity has loaded (`ctl.watermark.last_value`). The
next run reads rows changed after it, minus the *overlap*. The engine moves it only when every
step returned 0, 1 or 2.

**Window.** The `(from, to]` range of change times one run read for an entity. Stored per entity
in `ctl.run.params.windows` (the `to` end).
