# Control schema reference

This is the reference for every table the pipelines use to describe and audit themselves: the
`ctl` schema in Postgres (pipeline metadata, runs, steps, watermarks, checks, backfills, P2, P4
and P5 control tables), the `quarantine` tables, and the Databricks `ctl` and `gov` tables of
P3 and P6. For each table it says where it is created, who writes it, who reads it, and every
column. It also lists the return codes 0 to 4, the keys of `ctl.run.params`, every step name in
`ctl.step_log`, and every observation metric. Column lists are copied from the migrations and
the DDL in the code, so they match the database.

New to the words? See the [glossary](glossary.md). For what to do with these tables day to day,
see the [operations manual](operations-manual.md).

## Contents

1. [Schemas and where tables come from](#1-schemas-and-where-tables-come-from)
2. [Return codes](#return-codes)
3. [Pipeline metadata: `ctl.pipeline`, `ctl.pipeline_entity`, `ctl.column_map`, `ctl.quality_rule`](#3-pipeline-metadata)
4. [Runs: `ctl.run`, run params, run status](#4-runs-ctlrun)
5. [Steps: `ctl.step_log` and every step name](#5-steps-ctlstep_log)
6. [State: `ctl.watermark`](#6-state-ctlwatermark)
7. [Checks: `ctl.reconciliation` and `ctl.observation`](#7-checks)
8. [API extracts: `ctl.api_extract`, `ctl.schema_snapshot`](#8-api-extracts)
9. [Backfills: `ctl.backfill`, `ctl.backfill_interval`](#9-backfills)
10. [Quarantine tables](#10-quarantine-tables)
11. [P2 control tables: `ctl.replay_interval`, `ctl.landing_file`](#11-p2-control-tables)
12. [P5 control tables (counterparty matching)](#12-p5-control-tables)
13. [P4 control tables (streaming)](#13-p4-control-tables)
14. [Databricks tables: P3 `ctl.p3_*` and P6 `gov.*`](#14-databricks-tables)
15. [Neighbour tables worth knowing](#15-neighbour-tables)
16. [Useful queries](#16-useful-queries)

---

## 1. Schemas and where tables come from

Migration `0001` creates seven schemas: `src`, `bronze`, `silver`, `gold`, `quarantine`, `ctl`
and `stage`. Migration `0002` adds `replay`.

```mermaid
flowchart LR
  src[(src<br/>replayed Berka bank)] --> bronze[(bronze<br/>append-only)]
  bronze --> stage[(stage<br/>work tables)]
  stage --> silver[(silver)]
  stage -- failing rows --> quarantine[(quarantine)]
  silver --> gold[(gold)]
  ctl[(ctl<br/>metadata, runs, checks)] -. describes and audits .- bronze
  ctl -. .- silver
  ctl -. .- gold
```

Tables reach the database in three ways. Knowing which one matters when a table is missing.

| How | Tables | When it runs |
|---|---|---|
| Alembic migration (`engine db upgrade`) | `ctl.pipeline`, `ctl.pipeline_entity`, `ctl.column_map`, `ctl.quality_rule`, `ctl.run`, `ctl.step_log`, `ctl.watermark`, `ctl.reconciliation`, `ctl.observation` (0001); `src.*`, `replay.*` (0002); `ctl.api_extract`, `ctl.schema_snapshot` (0003); `src.outbox`, `src.debezium_heartbeat` (0004) | Once per release |
| Idempotent DDL in code (`CREATE TABLE IF NOT EXISTS`) | `ctl.backfill`, `ctl.backfill_interval` (`de_core/engine/backfill.py`); `ctl.replay_interval` (`e1/p2/berka.py`); `ctl.landing_file` (`e1/p2/dld_landing.py`); P5 `ctl.*` (`sql/e1/p5/ddl/*.sql`); P4 `ctl.*` (`streaming/sql/*.sql`); every quarantine table | The first time the code that needs them runs |
| Databricks SQL in the bundles | `ctl.p3_*`, `quarantine.binance__trade` (`spark/e1_p3/sql/`); `gov.*` (`spark/e1_p6/sql/`) | When the bundle job runs |

The second group is deliberate: tables defined by one pipeline's YAML or one epic's code don't
get Alembic revisions, so parallel branches never create two migration heads.

---

## Return codes

Every run and every step reports one of five codes. They are defined once, in
`de_core/errors/exceptions.py` (`ReturnCode`), and mirrored in
`e1/orchestration/dag_spec.py` for the Airflow side.

| Code | Name | Meaning | Watermark (engine) | Gold (engine) | Airflow task | Backfill interval status |
|---|---|---|---|---|---|---|
| 0 | `SUCCESS` | Loaded, nothing quarantined | Moves | Written | Succeeds | `succeeded` |
| 1 | `SUCCESS_WITH_QUARANTINE` | Loaded; some rows went to quarantine, below the threshold | Moves | Written | Succeeds | `succeeded` |
| 2 | `NO_NEW_DATA` | Nothing new to load, or another run held the pipeline lock | Moves if a window was read | Written (often 0 rows) | Succeeds | `no_new_data` |
| 3 | `QUALITY_THRESHOLD_BREACHED` | A quality gate closed: quarantine share above the threshold, a `fail` rule broke, or a gold check failed | Stays | Not written (silver breach) or rolled back (gold check) | Succeeds, but a quality gate on 3 skips downstream tasks | `failed` |
| 4 | `FAILURE` | The run or step failed (an exception) | Stays | Rolled back | Raises, so Airflow retries | `failed` |

How a run's code is combined from its steps (`de_core.engine.run.combine`): the most severe
step code wins (4 > 3 > 1 > 0 = 2); if every step returned 2, the run returns 2; a mix of 2 and
0 returns 0.

### Run status for each code

`ctl.run.status` is `running`, `succeeded`, `failed` or `skipped`. Every writer (`engine run`,
`extract`, `reprocess`, `reconcile-keys`, the API pipelines and their gold, P2 DLD, P1
`gold dims|facts` and `fx bootstrap`, `match run`) maps a return code to a status with one
function, `de_core.errors.run_status`:

| Code | 0 | 1 | 2 | 3 | 4 |
|---|---|---|---|---|---|
| `ctl.run.status` | succeeded | succeeded | skipped | failed | failed |

Rows written before this mapping existed can differ (code 3 was `succeeded` for the API
pipelines, reprocess and P5; code 1 was `failed` for the P1 gold and fx commands; code 2 was
`succeeded`), so `return_code` is still the safer filter over old history.

### Exit codes of the CLI

Every `engine` command that produces a return code exits with it:

| Command | Exit code |
|---|---|
| `engine run`, `extract`, `validate`, `silver`, `reprocess`, `reconcile-keys` | The run's return code 0-4 |
| `engine pipeline entity`, `engine pipeline gold`, `engine match run` | The run's return code |
| `engine gold dims`, `engine gold facts`, `engine fx bootstrap` | The run's return code (2 when the lock is held) |
| `engine backfill run` | 0 if no interval failed, else 4 |
| `engine backfill verify` | 0 when no duplicate keys, else 3 |
| `engine drift-check` | 0, or 4 on a breaking change |
| Any command, bad option or missing DSN (`pass --target-dsn or set E1BANK_DSN`), a refused `match review` decision, `reprocess` on an API pipeline's quarantine table | **64** (`EX_USAGE`) |
| Any command, a config error or an uncaught exception (for example a refused connection) | **4**, one line on stderr (`DE_DEBUG=1` for the traceback); an open run is closed with code 4 |

So in a shell script, exit 2 always means "no new data / skipped" and 64 means "you called it
wrong".

---

## 3. Pipeline metadata

`engine config apply <pipeline.yaml>` (and every `engine run`, `engine validate`,
`engine silver` and `engine pipeline entity`, which apply the config first) writes these four
tables in one transaction. Applying the same file twice leaves the same rows. An entity removed
from the YAML is disabled, not deleted, so its watermark survives.

```mermaid
erDiagram
  PIPELINE ||--o{ PIPELINE_ENTITY : has
  PIPELINE_ENTITY ||--o{ COLUMN_MAP : maps
  PIPELINE_ENTITY ||--o{ QUALITY_RULE : checks
  PIPELINE_ENTITY ||--o| WATERMARK : "state of"
  PIPELINE ||--o{ RUN : runs
  RUN ||--o{ STEP_LOG : logs
  RUN ||--o{ RECONCILIATION : counts
  RUN ||--o{ OBSERVATION : measures
  RUN ||--o{ API_EXTRACT : calls
```

### `ctl.pipeline`

One row per pipeline id. Created by migration 0001. Written by `de_core.config.apply`. Read by
every run (the run's foreign key) and by the Inspector's Pipelines screen.

| Column | Type | Null | Default | Meaning |
|---|---|---|---|---|
| `pipeline_id` | text | no (PK) | | `pipeline.id` from the YAML, e.g. `e1_p1_core_banking` |
| `version` | integer | no | | The YAML's top-level `version` (the config format, `2` for every pipeline), not a release number. Check `> 0` |
| `owner` | text | no | | `pipeline.owner` |
| `description` | text | yes | | `pipeline.description` |
| `config_hash` | char(64) | no | | SHA-256 of the applied config |
| `enabled` | boolean | no | `true` | Set back to true on every apply |
| `applied_at` | timestamptz | no | `now()` | Last apply |

### `ctl.pipeline_entity`

One row per pipeline and entity. Written by `config apply`. Read by extract, validation, silver,
reconcile-keys and the Inspector.

| Column | Type | Null | Default | Meaning |
|---|---|---|---|---|
| `pipeline_id` | text | no (PK, FK → `ctl.pipeline`, cascade) | | |
| `entity` | text | no (PK) | | Entity name, e.g. `transaction` |
| `source_table` | text | no | | Table (or API resource) in the source |
| `bronze` | text | no | | Bronze table, e.g. `bronze.berka__trans` |
| `silver` | text | yes | | Silver table, e.g. `silver.transaction` |
| `load_type` | text | no | | `full`, `watermark` or `cdc` |
| `primary_key` | text[] | no | | Natural key columns; at least one |
| `watermark_column` | text | yes | | Required when `load_type = 'watermark'` |
| `overlap` | interval | no | `0` | Re-read window before the stored watermark (P1: `00:05:00`) |
| `source_filter` | text | yes | | SQL condition applied at the source |
| `dedup_order` | text[] | yes | | Which duplicate to keep, e.g. `{_src_updated_at desc}` |
| `quarantine_table` | text | yes | | `route.quarantine`, else `quarantine.<silver table name>` |
| `enabled` | boolean | no | `true` | False when the entity left the YAML or is disabled |

Checks: `cardinality(primary_key) > 0`; `load_type <> 'watermark' OR watermark_column IS NOT NULL`.

### `ctl.column_map`

One row per target column. Rewritten (delete then insert) for the entity on each apply. Read by
the silver transform compiler and by the Inspector's PII masking.

| Column | Type | Null | Default | Meaning |
|---|---|---|---|---|
| `pipeline_id`, `entity` | text | no (PK, FK → `ctl.pipeline_entity`, cascade) | | |
| `ordinal` | integer | no (PK) | | Position in the YAML, from 1 |
| `source_columns` | text[] | no | | One or more source columns |
| `target_column` | text | no (unique per entity) | | Silver column |
| `target_type` | text | yes | | SQL type, e.g. `numeric(12,2)` |
| `transform` | text | yes | | e.g. `code_map(k_symbol)`, `signed_amount` |
| `default_value` | text | yes | | Value when the transform yields null |
| `is_pii` | boolean | no | `false` | From `pii: true`; the Inspector masks these |
| `references` | text | yes | | `schema.table.column` the value must exist in |
| `on_missing` | text | yes | | `quarantine`, `inferred_member` or `null` |
| `rule_ids` | text[] | no | `{}` | Inline rule ids on this column |

### `ctl.quality_rule`

One row per rule and entity. Two writers share it:

- `config apply` writes the inline column shorthands (`rules: [non_negative]`) with
  `rule_id = <pipeline>.<entity>.<column>.<rule>` and a plain SQL pass predicate in `expression`.
- `de_core.validate.registry.apply_profile` (called by `engine validate`, `engine silver`,
  `engine reprocess` and `engine run`) writes the `quality.yaml` rules with
  `rule_id = <pipeline>.<id>`, or `<pipeline>.<id>@<entity>` when one rule covers several
  entities (`entity: "*"`). `expression` holds the whole rule as JSON, so a run rebuilds it from
  `ctl` alone. Applying a profile replaces only rows whose expression starts with `{`.

| Column | Type | Null | Default | Meaning |
|---|---|---|---|---|
| `rule_id` | text | no (PK) | | See above, e.g. `e1_p1_core_banking.T02` |
| `pipeline_id`, `entity` | text | no (FK → `ctl.pipeline_entity`, cascade) | | |
| `kind` | text | no | | `null`, `unique`, `range`, `allowed`, `regex`, `reference`, `cross_column`, `cross_table`, `statistical` |
| `expression` | text | no | | SQL predicate (inline) or rule JSON (profile) |
| `severity` | text | no | | `warn` or `error` |
| `action` | text | no | | `quarantine`, `warn`, `fail` or `fix` |
| `enabled` | boolean | no | `true` | Disabled rules are not loaded |

Index: `quality_rule_entity_idx (pipeline_id, entity)`.

---

## 4. Runs: `ctl.run`

One row per run of any command that touches a pipeline: `engine run`, standalone `extract`,
`reprocess`, `reconcile-keys`, API pipeline entity and gold runs, P1 gold and FX builds, P5
matching. Created by migration 0001.

| Column | Type | Null | Default | Meaning |
|---|---|---|---|---|
| `run_id` | bigint identity | no (PK) | | The id every other table points at |
| `pipeline_id` | text | no (FK → `ctl.pipeline`) | | |
| `config_hash` | char(64) | no | | Hash the run used (a resumed run updates it) |
| `params` | jsonb | no | `{}` | What the run was asked to do and what it found; keys below |
| `started_at` | timestamptz | no | `now()` | |
| `ended_at` | timestamptz | yes | | Null while running |
| `status` | text | no | `running` | `running`, `succeeded`, `failed`, `skipped` |
| `return_code` | smallint | yes | | 0 to 4; required unless running |
| `rows_read` | bigint | no | 0 | Engine: rows read from the source; API: rows landed |
| `rows_written` | bigint | no | 0 | Engine: rows landed in bronze; API: rows merged into silver |
| `rows_quarantined` | bigint | no | 0 | Rows the run has in its pipeline's quarantine tables (any status); recomputed from those tables after each validation and silver load, so a re-validation never inflates it |

Checks: counts `>= 0`; `ended_at >= started_at`; `status = 'running' OR return_code IS NOT NULL`.
Index: `run_pipeline_started_idx (pipeline_id, started_at DESC)`.

### Run params keys

`params` is merged as the run goes (`params || new`). The keys depend on the writer.

**`engine run`** (`de_core/engine/run.py`):

| Key | Type | Set when | Meaning |
|---|---|---|---|
| `engine` | bool | Open | Always `true`: marks engine runs (only these can be resumed) |
| `mode` | text | Open | `incremental`, `backfill`, `rebuild`, or `skipped` (lock held) |
| `attempts` | int | Open, each resume | 1, then +1 per resume |
| `rebuild_layer` | text or null | Open | `gold`, `silver` or null |
| `backfill` | `[from, to]` or null | Open | ISO timestamps from `--from` / `--to` (either may be null). The Inspector spec calls these `backfill_from/to`; the stored key is this array |
| `extracted` | bool | After step 3 | Bronze landed; a later failure makes the run resumable |
| `windows` | object | After step 3 | `{entity: ISO high end of the window read, or null}`; empty for backfills; null for full loads |
| `resumed_at` | timestamp | Each resume | When the last resume started |
| `retries` | object | Close | `{step: retry count}` for `extract` and `transform`; `{}` when none |
| `failed_step` | text | On failure | `drift`, `schema_drift`, `extract`, `transform` or `observe` |
| `breach` | text or null | Close | On code 3, where the quality gate closed: `validation` (quarantine share or a `fail` rule; the run is not resumed) or `gold` (gold checks; resumable); null otherwise |

**Other writers:**

| Writer | Keys |
|---|---|
| `engine extract` (standalone) | `mode: "extract"`, `entities: [..]` |
| `engine reprocess` | `mode: "reprocess"`, `entity`, `rule` (or null) |
| `engine reconcile-keys` | `mode: "reconcile_keys"`, `entities: [..]` |
| `engine pipeline entity` (API pipelines) | `entity`, `mode` (`api` or `bulk`), `step: "load"`, `interval_start`, `interval_end` (when given) |
| `engine pipeline gold` | `step: "gold"`, then `silver_max_run_id` (the newest silver `_run_id` it has built from) |
| `engine gold dims` | `step: "gold_dims"`, `as_of`, `dates` |
| `engine gold facts` | `step: "gold_facts"`, `since`, `clock` |
| `engine fx bootstrap` | `step: "fx_bootstrap"`, `start`, `end`, `csv` |
| `engine match run` | `steps: "standardise..metrics"`, `run_date`, plus the run summary at close; a locked run has `steps: "locked"`, `locked: true` |

### Run lifecycle (engine)

```mermaid
stateDiagram-v2
  [*] --> skipped: pipeline lock held (code 2)
  [*] --> running: lock taken, run opened
  running --> succeeded: code 0 or 1
  running --> skipped: code 2 (nothing new)
  running --> failed: code 3 or 4
  failed --> running: next engine run resumes it\n(failed + incremental + extracted,\nnot a validation breach)
  succeeded --> [*]
  skipped --> [*]
```

A failed run is resumed only when it was an `incremental` engine run that landed bronze
(`params.extracted = true`) and it is the pipeline's latest non-skipped engine run. A code-3
run whose breach came from validation (`params.breach = "validation"`) is not resumed: the next
run leaves it closed and starts a new run. A code-3 run from gold (`params.breach = "gold"`) is
resumed. See
[operations manual: resume](operations-manual.md#7-retries-and-resume).

---

## 5. Steps: `ctl.step_log`

One row per step, in order. A resumed run keeps the earlier attempt's rows and continues the
numbering, so you see every attempt.

| Column | Type | Null | Default | Meaning |
|---|---|---|---|---|
| `run_id` | bigint | no (PK, FK → `ctl.run`, cascade) | | |
| `step_no` | integer | no (PK) | | 1, 2, 3, … within the run |
| `step` | text | no | | Step name (below) |
| `entity` | text | yes | | Entity, gold table, or null for run-level steps |
| `status` | text | no | | `running`, `succeeded`, `failed`, `skipped` |
| `return_code` | smallint | yes | | 0 to 4; null on `rule:` rows |
| `rows` | bigint | yes | | Rows the step handled |
| `message` | text | yes | | Free text or a JSON summary (below) |
| `started_at` | timestamptz | no | `now()` | |
| `ended_at` | timestamptz | yes | | |

### Every step name

**`engine run`**, in the order they appear:

| Step | Entity | Message | Written by |
|---|---|---|---|
| `lock` | null | `pipeline lock taken`, `resumed, attempt N`, or (skipped run) `another run holds the pipeline lock` | `de_core/engine/run.py` |
| `schema_drift` | null | `N entities checked, M added`, or skipped: `not a postgres source` | `de_core/engine/run.py` |
| `extract_bronze` | entity | Source reference `src.<table>[<low>,<high>]`; code 0, or 2 when 0 rows | `de_core/load/extract_run.py` |
| `rule:<rule_id>` | entity | JSON `{"action", "reason"}`, plus `value` and `breached` for statistical rules; `status = skipped` with `<table> missing` when a referenced table is absent | `de_core/validate/engine.py` |
| `validate` | entity | JSON `{"rows_in", "fixed", "deduplicated", "quarantined", "rows_out", "quarantine_share", "threshold"}` | `de_core/validate/engine.py` |
| `rebuild_silver` | null | `silver rebuilt from N bronze runs [..]; M delete flags carried over` (`--rebuild-layer silver` only) | `de_core/engine/run.py` |
| `silver_merge` | entity | JSON `{"bronze_rows", "fixed", "deduplicated", "quarantined_source", "quarantined_target", "staged", "inserted", "updated", "unchanged", "warnings", "quarantine_share", "reconciled"}` | `de_core/silver/run.py` |
| `gold` | null | skipped, code 3: `silver breached its quality threshold: gold not written` | `de_core/engine/run.py` |
| `gold:<sql file stem>` | gold table | P1: `inserted N, updated N, inferred N` (dims) or `rows N` (facts), e.g. `gold:010_dim_date`, `gold:040_fact_transaction_upsert` | `e1/p1/gold_dims.py`, `e1/p1/gold_facts.py` |
| `gold:check` | null | failed, code 3: `no CZK rate in silver.fx_rate_daily for …` or `gold does not reconcile with silver: …` | `e1/p1/engine_steps.py` |
| `watermark` | null | `N entities advanced`, or skipped: `a step returned 3 or 4: the watermark stays` | `de_core/engine/run.py` |
| `observe` | null | `N observations, M breached` | `de_core/engine/run.py` |
| `failed:<step>` | null | The exception text (up to 2,000 characters); `<step>` is `drift`, `schema_drift`, `extract`, `transform` or `observe` | `de_core/engine/run.py` |

**`engine silver`** run on its own adds `schema_drift` (failed, code 4) when the drift check
raises, then the same `rule:`, `validate` and `silver_merge` rows under the bronze run's id.

**Other commands:**

| Command | Steps |
|---|---|
| `engine reprocess` | `reprocess` (entity; message JSON `{"checked", "resolved", "discarded", "still_open", "rule"}`) |
| `engine reconcile-keys` | `reconcile_keys` per entity (message JSON `{"mode", "source_keys", "silver_rows", "missing", "deleted", "revived"}`) |
| `engine pipeline entity` | `extract` (message `<mode>: N http calls`), `silver` (`staged N, quarantined N, duplicates N`), `error` (exception) |
| `engine pipeline gold` | `gold` (entity = gold table) |
| `engine gold dims`, `engine gold facts` | `gold:<sql file stem>` |
| `engine match run` | `lock`, `standardise`, `block`, `score`, `decide`, `cluster`, `review`, `golden`, `metrics` |

---

## 6. State: `ctl.watermark`

One row per pipeline and entity with a watermark: the high end of the last window that
committed. Written by `engine run` (step 7, only when every step returned 0, 1 or 2) and by
`engine extract --advance-watermark`. Read by the next extract, and by the Inspector's freshness
checks.

| Column | Type | Null | Default | Meaning |
|---|---|---|---|---|
| `pipeline_id`, `entity` | text | no (PK, FK → `ctl.pipeline_entity`, cascade) | | |
| `last_value` | text | yes | | ISO timestamp with time zone, e.g. `2026-12-14T12:27:14.104400+00:00` |
| `last_run_id` | bigint | yes (FK → `ctl.run`) | | Run that moved it |
| `updated_at` | timestamptz | no | `now()` | When it moved; the Inspector's "watermark age" |

A `full` entity (P1 `district`) has no watermark row: its window is null.

---

## 7. Checks

### `ctl.reconciliation`

Row counts per run, entity and layer. One row per combination (upserted).

| Column | Type | Null | Default | Meaning |
|---|---|---|---|---|
| `run_id` | bigint | no (PK, FK → `ctl.run`, cascade) | | |
| `entity` | text | no (PK) | | Entity, or `transaction:gold` / `account_balance:gold` for P1 gold checks |
| `layer` | text | no (PK) | | `src`, `api`, `file`, `bronze`, `silver`, `quarantine`, `gold`, `sink` |
| `row_count` | bigint | no | | |
| `amount_total` | numeric(18,2) | yes | | Sum of amounts (P1 gold checks only) |
| `matches_source` | boolean | yes | | Whether this layer reconciles (null: not judged) |
| `checked_at` | timestamptz | no | `now()` | |

Who writes which layer:

| Layer | Writer | `matches_source` means |
|---|---|---|
| `src` | engine extract | Rows read = rows landed |
| `bronze` | engine extract; API extract | Engine: always equal to `src`; API: landed rows = the total the API reported |
| `api`, `file` | API extract (`de_core/extract/runner.py`) | Null; `row_count` is the total the source reported |
| `silver`, `quarantine` | engine silver | silver staged + quarantined + duplicates dropped = bronze rows of the run |
| `silver`, `gold` (entity `<x>:gold`) | P1 gold facts | gold count and amount equal silver's |
| `sink` | allowed by the check constraint; nothing writes it yet | |

### `ctl.observation`

Metrics measured after every `engine run` (step 8) by `de_core/observe/checks.py`. A breach logs
the warning `observation outside its band` and never changes the return code. Only `engine run`
writes observations; API pipelines don't.

| Column | Type | Null | Default | Meaning |
|---|---|---|---|---|
| `run_id` | bigint | no (PK, FK → `ctl.run`, cascade) | | |
| `entity` | text | no (PK) | | |
| `metric` | text | no (PK) | | Below |
| `value` | numeric | yes | | Null when nothing could be measured |
| `expected_low`, `expected_high` | numeric | yes | | The band; null when there is no band yet |
| `breached` | boolean | no | `false` | `value` outside the band |
| `observed_at` | timestamptz | no | `now()` | |

Index: `observation_breached_idx (entity, metric) WHERE breached`.

### Every observation metric

| Metric | Value | Band | Config key |
|---|---|---|---|
| `freshness_s` | Seconds since the newest `_src_updated_at` in silver (live rows only) | `[0, freshness_max]` in seconds; none if `freshness_max` is unset | `observability.freshness_max` (P1: `15m`) |
| `volume` | Bronze rows this run landed for the entity (`ctl.reconciliation` layer `bronze`) | Median of the last 7 succeeded runs ± `volume_band`; no history, no band | `observability.volume_band` (P1: `0.5` = ±50%) |
| `null_rate:<column>` | Share of nulls in the silver rows this run wrote | Key columns `[0, 0]`; other columns no band (recorded only) | `observability.null_rate`: `key_columns` (primary key plus reference columns), `all`, `none`, or a list |
| `p50:<column>`, `p95:<column>` | Median and 95th percentile of the column over the rows this run wrote | Median of the last 7 runs' values ± `volume_band` | `observability.distribution` (P1: `[amount_czk]`) |

A note on small batches: a day with a handful of rows sits far below a band built on busier
days, so `volume` and `p50`/`p95` breach often on the fixture bank. That is expected.

---

## 8. API extracts

Both tables come from migration 0003 and are written by `de_core/extract/runner.py` during
`engine pipeline entity`.

### `ctl.api_extract`

One row per HTTP call or file download.

| Column | Type | Null | Default | Meaning |
|---|---|---|---|---|
| `extract_id` | bigint identity | no (PK) | | |
| `run_id` | bigint | no (FK → `ctl.run`, cascade) | | |
| `source` | text | no | | `<pipeline>.<mode>`, e.g. `e1_p2_cfpb.api` |
| `endpoint` | text | no | | |
| `params_hash` | char(64) | no | | Hash of the request parameters |
| `page` | integer | yes | | Page number, `> 0` |
| `http_status` | smallint | yes | | 100 to 599 |
| `rows_returned` | integer | no | | |
| `source_reported_total` | integer | yes | | Total the API said it has |
| `retry_count` | smallint | no | 0 | |
| `duration_ms` | integer | no | | |
| `extracted_at` | timestamptz | no | `now()` | |

Indexes: `api_extract_run_idx (run_id)`, `api_extract_source_idx (source, extracted_at)`.

### `ctl.schema_snapshot`

Every JSON field seen per source and entity: the API's schema drift record.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `source`, `entity`, `field_name` | text | no (PK) | |
| `json_type_seen` | text | no | `string`, `number`, `boolean`, `object`, `array`, `null` |
| `first_seen_run_id`, `last_seen_run_id` | bigint | no | `last >= first` |
| `status` | text | no | `expected`, `new`, `missing` |

---

## 9. Backfills

Created on first use by `de_core.engine.backfill.ensure_backfill_tables` (any `engine backfill`
command). Written by `engine backfill create|run|record|verify`. Read by `engine backfill
status|list` and the Inspector's Backfills screens.

### `ctl.backfill`

| Column | Type | Null | Default | Meaning |
|---|---|---|---|---|
| `backfill_id` | bigint identity | no (PK) | | |
| `dag_id` | text | no | | DAG being backfilled |
| `from_date`, `to_date` | date | no | | Inclusive; `to_date >= from_date` |
| `timezone` | text | no | `Asia/Dubai` | Days are cut at midnight here |
| `max_parallel` | smallint | no | 3 | 1 to 16 |
| `status` | text | no | `planned` | `planned`, `running`, `succeeded`, `partial`, `failed` |
| `requested_by` | text | no | | `--requested-by`, else `$USER` |
| `requested_at` | timestamptz | no | `now()` | |
| `started_at`, `finished_at` | timestamptz | yes | | |
| `intervals_total`, `intervals_succeeded`, `intervals_failed` | integer | no | 0 | Recomputed from the intervals on each update; `succeeded` counts `no_new_data` too |
| `duplicate_keys` | bigint | yes | | Set by `engine backfill verify` |
| `notes` | text | yes | | |

Index: `backfill_dag_idx (dag_id, requested_at DESC)`.

### `ctl.backfill_interval`

| Column | Type | Null | Default | Meaning |
|---|---|---|---|---|
| `backfill_id` | bigint | no (PK, FK, cascade) | | |
| `interval_start` | timestamptz | no (PK) | | Midnight Asia/Dubai, in UTC (e.g. `2026-10-31T20:00:00+00:00` for 1 Nov) |
| `interval_end` | timestamptz | no | | Next midnight; `> interval_start` |
| `status` | text | no | `pending` | `pending`, `running`, `succeeded`, `no_new_data`, `failed` |
| `return_code` | smallint | yes | | Null when the task raised |
| `attempts` | smallint | no | 0 | +1 each time it is marked running |
| `started_at`, `finished_at` | timestamptz | yes | | |
| `error` | text | yes | | Exception text (first 2,000 characters) or `--error` |

```mermaid
stateDiagram-v2
  state "ctl.backfill" as B {
    [*] --> planned
    planned --> running: an interval starts or finishes\nwhile others are pending
    running --> succeeded: none failed
    running --> partial: some failed
    running --> failed: all failed
    planned --> succeeded: all recorded, none failed
    planned --> partial
  }
```

---

## 10. Quarantine tables

A quarantine table holds rows a quality rule kept out of silver, with the rule that caught
them. There is one table per entity, named by `route.quarantine` or `quarantine.<silver name>`.
They are created on first use and gain new batch columns over time; columns are never dropped.
Three layouts exist.

### Engine layout (Postgres-source pipelines: P1)

Created by `de_core/validate/quarantine.py` (`ensure_quarantine`). The batch's own columns come
first, with **source** column names and types as in bronze (a row that fails a target-layer
rule is also stored as its source row, so the table keeps one shape). Then:

| Column | Type | Null | Default | Meaning |
|---|---|---|---|---|
| *(batch columns)* | as bronze | yes | | e.g. `trans_id`, `account_id`, `amount`, `type`, … plus bronze audit columns `_run_id`, `_ingested_at`, `_source_ref`, `_row_hash`, `_src_updated_at` |
| `quarantine_id` | bigint identity | no (PK) | | |
| `rule_id` | text | no | | First rule the row broke, e.g. `e1_p1_core_banking.T02` |
| `reason` | text | no | | The rule's `reason`, e.g. `NEGATIVE_AMOUNT` (else the rule id in upper case) |
| `failed_rules` | text[] | no | | Every quarantine rule the row broke |
| `status` | text | no | `open` | `open`, `resolved`, `discarded` |
| `run_id` | bigint | no | | Run that quarantined it |
| `quarantined_at` | timestamptz | no | `now()` | |
| `resolved_run_id` | bigint | yes | | Reprocess run that resolved or discarded it |

Index: `<table>_status_idx (status, rule_id)`.

```mermaid
stateDiagram-v2
  [*] --> open: rule fails in validate or silver
  open --> resolved: engine reprocess, row now passes\n(re-staged for silver)
  open --> discarded: engine reprocess --discard, still fails
  open --> [*]: deleted when the same run is re-validated (resume)
```

When a run is re-validated (a resume, or `engine silver --run-id` for the same run), its
still-`open` rows are deleted first and the batch is checked again, so the same row is not
quarantined twice. `resolved` and `discarded` rows are kept.

### API pipeline layout (P2 CFPB, FDIC, DLD; P5 GLEIF)

Created by `de_core/pipeline/tables.py` (`engine tables ensure`, `engine config apply
--create-tables`, or the first `engine pipeline entity`). The entity's **target** columns
(silver names and types) come first, then:

| Column | Type | Null | Default |
|---|---|---|---|
| `rule_id` | text | no | |
| `reason` | text | no | |
| `status` | text | no | `open` (`open`, `resolved`, `discarded`) |
| `resolved_run_id` | bigint | yes | |
| `_run_id` | bigint | no | |
| `_ingested_at` | timestamptz | no | `now()` |
| `_source_ref` | text | yes | |
| `payload` | jsonb | yes | The original record |

There is no `quarantine_id` and no `failed_rules`. The Inspector shows `–` for the id and
`[rule_id]` for the rule list. `engine reprocess` reads `quarantine_id`, so it works on
engine-layout tables only.

### Databricks layout (P3 trades)

`<catalog>.quarantine.binance__trade` (`spark/e1_p3/sql/silver_trade.sql`):

| Column | Type | Meaning |
|---|---|---|
| `quarantine_id` | STRING | SHA-256 of `_source_ref` and `raw_line`; MERGE key |
| `raw_line` | STRING | The line as read |
| `symbol` | STRING | From the path |
| `period` | STRING | `YYYY-MM` or `YYYY-MM-DD` |
| `_source_ref` | STRING | File path |
| `rule_id` | STRING | `B02`, `S01`, `S03` or `DRIFT` |
| `reason` | STRING | Short text |
| `status` | STRING | `open`, `resolved`, `discarded` |
| `run_id` | BIGINT | Run that quarantined the line |
| `resolved_run_id` | BIGINT | Run that resolved or discarded it |
| `quarantined_at` | TIMESTAMP | UTC |

---

## 11. P2 control tables

### `ctl.replay_interval`

Created and written by `e1.p2.berka.advance_replay` (task `replay_advance` of
`e1_berka_daily`). One row per DAG data interval, so a retried or backfilled interval never
replays a second day.

| Column | Type | Null | Default | Meaning |
|---|---|---|---|---|
| `interval_start` | timestamptz | no (PK) | | Airflow data interval start |
| `interval_end` | timestamptz | no | | |
| `replay_date` | date | yes | | Day replayed (null once exhausted) |
| `status` | text | no | | `pending` (advance in flight), `done`, `exhausted` (no staged data left) |
| `recorded_at` | timestamptz | no | `now()` | |

### `ctl.landing_file`

Created by `e1.p2.dld_landing.ensure_registry`; written by the DLD loader. One row per landed
file, keyed by content hash, so the same file is never loaded twice.

| Column | Type | Null | Default | Meaning |
|---|---|---|---|---|
| `file_sha256` | char(64) | no (PK) | | |
| `source` | text | no | | `dld` |
| `dataset` | text | no | | e.g. `transactions` |
| `file_name` | text | no | | |
| `size_bytes` | bigint | no | | |
| `status` | text | no | | `loaded` or `failed` |
| `run_id` | bigint | yes | | |
| `return_code` | smallint | yes | | |
| `rows_landed` | bigint | yes | | |
| `archived_path` | text | yes | | Where the file was moved after loading |
| `error` | text | yes | | |
| `first_seen_at`, `updated_at` | timestamptz | no | `now()` | |

Index: `landing_file_dataset_idx (source, dataset)`.

---

## 12. P5 control tables

Created by the DDL in `sql/e1/p5/ddl/` (applied by `e1.p5.match.ensure_tables` and
`e1.p5.gleif.ensure_objects`). Written by `engine match run` and `engine match review …`.

### `ctl.gleif_load`

One row per GLEIF golden copy file loaded.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `file_type` | text | no (PK) | `lei2` or `rr` |
| `publish_id` | text | no (PK) | `YYYYMMDD-HHMM` from the file name |
| `published_at` | timestamptz | yes | `publish_id` as UTC |
| `delta_type` | text | yes | `IntraDay`, `LastDay`, `LastWeek`, `LastMonth` |
| `source_url` | text | no | |
| `run_id` | bigint | no (PK) | |
| `rows_read` | bigint | no | Rows in the file |
| `rows_kept` | bigint | no | After the US/AE and watermark filters |
| `return_code` | smallint | no | |
| `loaded_at` | timestamptz | no | default `now()` |

Index: `gleif_load_latest (file_type, published_at DESC)`.

### `ctl.match_review`

One row per candidate pair queued for a person. At most one `open` row per pair.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `review_id` | bigint identity | no (PK) | |
| `pair_key` | char(64) | no | SHA-256 of the pair; stable across runs |
| `created_run_id`, `last_seen_run_id` | bigint | no | |
| `queue_reason` | text | no | `score_band`, `giant_cluster`, `multiple_lei` |
| `left_source`, `left_key`, `left_name`, `right_source`, `right_key`, `right_name` | text | no | Left sorts before right |
| `total_score` | numeric(5,4) | yes | 0 to 1 |
| `feature_scores` | jsonb | no | default `{}` |
| `status` | text | no | `open` (default), `decided`, `expired` |
| `decision` | text | yes | `match` or `no_match` |
| `decided_by`, `decided_at`, `reason` | | yes | All required (reason non-blank) once `decided` |
| `created_at` | timestamptz | no | default `now()` |

### `ctl.match_decision`

Reviewer decisions in force. A later decision or an undo closes the row (`valid_to`); that is
the unmerge path. At most one open decision per pair.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `pair_key` | char(64) | no (PK) | |
| `decision` | text | no | `match`, `no_match` |
| `review_id` | bigint | no (FK → `ctl.match_review`) | |
| `valid_from` | timestamptz | no (PK) | default `clock_timestamp()` |
| `valid_to` | timestamptz | yes | Null while in force |
| `closed_by`, `close_reason` | text | yes | |

### `ctl.counterparty_event`

Identity history of counterparties.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `event_id` | bigint identity | no (PK) | |
| `run_id` | bigint | no | |
| `event_type` | text | no | `created`, `merged`, `split`, `unmerged`, `retired`, `successor_set` |
| `counterparty_id` | text | no | `CP` + 8 digits |
| `related_counterparty_id` | text | yes | |
| `source_keys_moved` | jsonb | yes | |
| `cause` | text | no | `fuzzy_auto`, `deterministic`, `reviewer`, `fdic_merger`, `gleif_successor`, `new_record`, `source_removed` |
| `review_id` | bigint | yes | |
| `created_at` | timestamptz | no | default `now()` |

### `ctl.survivorship_audit`

One row per golden-record attribute decision (the first run writes all; later runs only
changes).

| Column | Type | Null | Meaning |
|---|---|---|---|
| `run_id`, `counterparty_id`, `attribute` | | no (PK) | `attribute`: `legal_name`, `country`, `region`, `city`, `entity_status`, `parent_lei` |
| `chosen_value`, `chosen_source`, `chosen_source_key` | text | yes | |
| `rule` | text | no | e.g. `priority:gleif>fdic>cfpb` |
| `candidates` | jsonb | no | Every source value considered |
| `created_at` | timestamptz | no | default `now()` |

### `ctl.match_metrics`

| Column | Type | Null | Meaning |
|---|---|---|---|
| `run_id`, `metric` | | no (PK) | e.g. `candidate_pairs`, `match_rate:<source>`, `precision` |
| `value` | numeric | no | |
| `previous_value` | numeric | yes | Same metric, previous run |
| `breached` | boolean | no | Outside its band (`e1/p5/metrics.py`) |
| `created_at` | timestamptz | no | default `now()` |

---

## 13. P4 control tables

Created by `streaming/sql/ctl_stream.sql` and `streaming/sql/price_stream.sql`, applied by
`streaming.ops.ddl.ensure_tables` (and `streaming.slot_guard`). See
[P4 streaming and CDC](pipelines/p4-streaming-and-cdc.md) for the jobs.

| Table | One row per | Columns | Written by |
|---|---|---|---|
| `ctl.replication_slot` | slot sample | `sampled_at`, `slot_name` (PK); `active`, `retained_wal_bytes`, `confirmed_flush_lsn` (pg_lsn), `level` (`ok`, `warn`, `critical`) | `python -m streaming.slot_guard` |
| `ctl.consumer_lag` | job, topic, partition sample | `sampled_at`, `job_name`, `topic`, `partition` (PK); `processed_offset`, `end_offset`, `lag` | `python -m streaming.ops.consumer_lag` |
| `ctl.stream_reconciliation` | micro-batch and partition | `job_name`, `batch_id`, `topic`, `partition` (PK); `start_offset`, `end_offset`, `messages_in`, `rows_applied`, `rows_skipped_older`, `rows_duplicate`, `rows_dlq`, `balanced` | `streaming.ops.reconcile`, `streaming.spark.price_minute` |
| `ctl.stream_watermark` | streaming job | `job_name` (PK); `max_event_ts`, `watermark_ts`, `delay_s`, `updated_at` | `streaming.spark.price_minute` |
| `ctl.coinbase_sequence_gap` | gap on a websocket connection | `connection_id`, `expected` (PK); `received`, `missing`, `detected_at`, `recorded_at` | `streaming.ops.gaps` |
| `ctl.stream_latency_check` | latency check | `checked_at`, `stream` (PK); `window_minutes`, `events`, `p50_ms`, `p95_ms`, `target_ms`, `breached`, `sustained` | `python -m streaming.ops.latency` (rule L01) |

---

## 14. Databricks tables

These live in Unity Catalog (`e1_bank_dev` or `e1_bank_prod`), not in Postgres.

### P3 (`spark/e1_p3/sql/`)

| Table | Columns |
|---|---|
| `ctl.p3_run` | `run_id` (PK, the job run id), `mode` (`daily`, `monthly_backfill`, `reprocess`), `symbols`, `started_at`, `ended_at`, `status` (`running`, `succeeded`, `failed`), `return_code` (0–4), `files_loaded`, `rows_bronze`, `rows_silver`, `rows_quarantined`, `files_before_optimize`, `files_after_optimize`, `config_hash` (SHA-256 of `databricks.yml`) |
| `ctl.p3_reconciliation` | `run_id`, `file_name`, `line_count`, `bronze_rows`, `silver_rows`, `quarantined_rows`, `duplicate_rows`, `missing_in_silver`, `matches` (line_count = bronze = silver + quarantined + duplicates) |
| `ctl.p3_observation` | `run_id`, `symbol`, `metric` (`freshness_hours`, `volume`, `trade_id_gaps`), `value`, `expected_low`, `expected_high`, `breached` |
| `ctl.p3_maintenance` | `run_id`, `table_name`, `operation` (`SET_PROPERTIES`, `OPTIMIZE`, `VACUUM`, `RESTORE`), `partition_filter`, `files_before`, `files_after`, `bytes_before`, `bytes_after`, `retention_hours`, `status` (`succeeded`, `failed`, `dry_run`, `skipped`), `detail`, `started_at`, `ended_at` |
| `ctl.p3_benchmark` | `run_id`, `symbol`, `trade_date`, `trade_count`, `seconds`, `target_seconds` (600), `met`, `salt_buckets`, `measured_at` |
| `bronze.binance__ingest_log` | `file_name` (PK), `symbol`, `granularity`, `period`, `checksum_expected`, `checksum_actual`, `status` (`verified`, `CHECKSUM_MISMATCH`, `MISSING_CHECKSUM`, `loaded`), `line_count`, `time_unit`, `downloaded_at`, `loaded_run_id` |

### P6 governance (`spark/e1_p6/sql/governance.sql`, generated by `python -m e1.governance.policy`)

| Table | Columns |
|---|---|
| `gov.hash_salt` | `salt_version` (PK), `salt`, `is_current`, `created_at`, `retired_at` |
| `gov.region_group_map` | `region` (PK), `group_name` (seeded with the eight Berka regions → `analysts_<region>`) |
| `gov.access_review` | `review_id` (PK), `review_quarter`, `principal`, `principal_type`, `securable`, `privilege`, `decision`, `reviewed_by`, `reviewed_at`, `revoked_at` |
| `gov.pii_scan_result` | `scan_id` (PK), `scanned_at`, `table_full_name`, `column_name`, `detector`, `sample_rows`, `match_rows`, `match_rate` (decimal 5,4), `current_classification`, `finding`, `status`, `resolved_at` |
| `gov.contract_test_result` | `run_id`, `check_name` (PK); `git_sha`, `ci_job_url`, `contract_id`, `contract_version`, `table_full_name`, `passed`, `details`, `ran_at` |
| `gov.cost_daily` | `usage_date`, `sku_name` (PK); `dbus`, `est_cost_usd`, `month_to_date_usd` |

### P6 recovery (`spark/e1_p6/sql/recovery.sql`, generated by `python -m e1.recovery.gov_tables`)

| Table | Columns |
|---|---|
| `gov.backup_log` | `backup_id` (yyyymmdd × 1000 + table ordinal), `table_full_name`, `clone_table`, `source_version`, `rows`, `bytes`, `started_at`, `ended_at`, `status` (`ok`, `failed`), `error` |
| `gov.restore_drill` | `drill_id` (yyyymmddHHMM), `table_full_name`, `clone_table`, `started_at`, `ended_at`, `duration_minutes` (RTO measured), `rpo_minutes`, `rto_met` (≤ 240), `rpo_met` (≤ 1440), `row_counts_match`, `checksum_match`, `notes` |
| `gov.retention_run` | `run_id`, `table_full_name`, `retention_class` (`R1`, `R2`, `R3`), `cutoff_date`, `rows_deleted`, `vacuumed`, `dry_run`, `ran_at` |
| `gov.drift_check` | `checked_at`, `resources_to_change`, `status` (`clean`, `drift`), `plan_url` |

Both generated files are checked in CI (`contracts` workflow and a test): regenerate them, never
edit them by hand.

---

## 15. Neighbour tables

Not control tables, but you will meet them while operating:

| Table | What it is |
|---|---|
| `src.replay_clock` | One row (`id = 1`): `replay_date`, `advanced_at`. The replayed bank's "today". P1's source filter reads it |
| `src.outbox` | One business event per row (`AccountOpened`, `TransactionPosted`, `LoanStatusChanged`), pruned by `engine replay prune-outbox` |
| `silver.code_map` | `domain`, `code` (PK), `english`, `notes`, `updated_at`; seeded from `code_map.yaml` on each silver load |
| `gold.facts_state` | `target` (PK), `silver_run_id`, `snapshot_through`, `last_gold_run_id`, `updated_at`: how far the P1 facts build has caught up |
| `stage.<entity>__src`, `stage.<entity>`, `stage.<entity>__keys`, `stage.<entity>__reprocess` | Unlogged work tables rebuilt by validation, silver, reconcile-keys and reprocess. Safe to drop between runs |
| `alembic_version` | The applied migration revision (`0004` today) |

Bronze audit columns, for reference: `_run_id`, `_ingested_at`, `_source_ref`, `_row_hash`,
`_src_updated_at` (Postgres sources); `payload`, `_run_id`, `_ingested_at`, `_source_ref`,
`_row_hash`, `_interval_start`, `_interval_end` plus the key columns as text (API sources).
Silver audit columns: `_run_id`, `_ingested_at`, `_source_ref`, `_row_hash`, `_src_updated_at`,
`is_deleted`.

---

## 16. Useful queries

The last ten runs of a pipeline:

```sql
SELECT run_id, status, return_code, params->>'mode' AS mode, params->>'attempts' AS attempts,
       rows_read, rows_written, rows_quarantined, started_at, ended_at - started_at AS took
FROM ctl.run WHERE pipeline_id = 'e1_p1_core_banking'
ORDER BY run_id DESC LIMIT 10;
```

Why a run did not return 0 (every step that was not a plain success):

```sql
SELECT step_no, step, entity, status, return_code, rows, left(message, 200) AS message
FROM ctl.step_log
WHERE run_id = 4 AND (status <> 'succeeded' OR return_code > 0)
ORDER BY step_no;
```

Real output from a run with two bad transactions out of eleven:

```text
 step_no |     step     |   entity    |  status   | rc | rows | message
---------+--------------+-------------+-----------+----+------+-----------------------------------------------
      29 | validate     | transaction | failed    |  3 |    9 | {"rows_in": 11, ..., "quarantined": 2, "rows_out": 9, "quarantine_share": 0.181818, "threshold": 0.01}
      47 | silver_merge | transaction | failed    |  3 |    1 | {"bronze_rows": 11, ..., "quarantined_source": 2, ...}
      52 | gold         |             | skipped   |  3 |      | silver breached its quality threshold: gold not written
      53 | watermark    |             | skipped   |  3 |      | a step returned 3 or 4: the watermark stays
```

Open quarantine by rule:

```sql
SELECT rule_id, reason, count(*) AS rows, min(quarantined_at) AS oldest
FROM quarantine.transaction WHERE status = 'open'
GROUP BY rule_id, reason ORDER BY rows DESC;
```

Watermark age per entity:

```sql
SELECT pipeline_id, entity, last_value, last_run_id, now() - updated_at AS age
FROM ctl.watermark ORDER BY age DESC;
```

Observation breaches of the last week:

```sql
SELECT o.run_id, o.entity, o.metric, o.value, o.expected_low, o.expected_high
FROM ctl.observation o JOIN ctl.run r USING (run_id)
WHERE o.breached AND r.started_at > now() - interval '7 days'
ORDER BY o.run_id DESC;
```

Layers that did not reconcile:

```sql
SELECT run_id, entity, layer, row_count, amount_total
FROM ctl.reconciliation WHERE matches_source IS FALSE ORDER BY run_id DESC;
```
