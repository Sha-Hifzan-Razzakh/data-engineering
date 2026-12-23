# Operations manual

How to run, watch and repair the E1 pipelines day to day. It covers what runs when, the morning
check, the life of one `engine run` (its eight steps and what commits where), return codes and
what to do about each, retries and resume, locks, quarantine and reprocessing, backfills and
rebuilds, hard-delete reconciliation, schema drift, API pipelines, streaming checks, the
counterparty review queue, and rollback and recovery. Every command shown exists in the repo;
the outputs are real, captured on a local database loaded with the test fixture bank.

Read alongside: [control schema reference](control-schema-reference.md) (every table and
column), [troubleshooting](troubleshooting.md) (symptom → cause → fix),
[Inspector user guide](inspector-user-guide.md) (the screens), the runbooks
[backfill](../e1/runbooks/backfill.md) and [release and rollback](../e1/runbooks/release_and_rollback.md),
and the [CLI reference](cli-reference.md) for every option.

## Contents

1. [What runs when](#1-what-runs-when)
2. [The morning check](#2-the-morning-check)
3. [The life of one engine run](#3-the-life-of-one-engine-run)
4. [Running P1 by hand, start to finish](#4-running-p1-by-hand-start-to-finish)
5. [Reading a run](#5-reading-a-run)
6. [Return codes and what to do](#6-return-codes-and-what-to-do)
7. [Retries and resume](#7-retries-and-resume)
8. [Locks](#8-locks)
9. [Quarantine and reprocessing](#9-quarantine-and-reprocessing)
10. [Backfills](#10-backfills)
11. [Rebuilds](#11-rebuilds)
12. [Hard deletes: reconcile-keys](#12-hard-deletes-reconcile-keys)
13. [Schema drift](#13-schema-drift)
14. [API pipelines (CFPB, FDIC, DLD)](#14-api-pipelines-cfpb-fdic-dld)
15. [Streaming checks (P4)](#15-streaming-checks-p4)
16. [Counterparty review queue (P5)](#16-counterparty-review-queue-p5)
17. [Rollback and recovery](#17-rollback-and-recovery)
18. [Logs and alerts](#18-logs-and-alerts)
19. [Assist](#19-assist)

---

## 1. What runs when

Airflow DAGs are defined in `airflow/config/dags/*.yaml` (times in Asia/Dubai). Databricks jobs
are in the bundles under `spark/`. The streaming checks run as one long process.

| Job | Where | When (Asia/Dubai) | What it does |
|---|---|---|---|
| `e1_berka_daily` | Airflow | `0 1 * * *`, 01:00 daily | `replay_advance` (`e1.p2.berka.advance_replay`, one Berka day into `src`) → `p1_engine` (`e1.p2.berka.run_p1_engine`, one `engine run` of P1) |
| `e1_gold_daily` | Airflow | When assets `e1/silver/berka` and `e1/silver/fx_rate_daily` update | `build_dimensions` → `build_facts` → `reconcile` (`e1.p2.gold.*`) |
| `e1_cfpb_daily` | Airflow | `0 6 * * *`, 06:00 daily | `load` (last 30 days of complaints, pool `cfpb_api`) → `build_gold` |
| `e1_dld_daily` | Airflow | `0 7 * * *`, 07:00 daily | `load` (DLD files from the landing folder) → `build_gold` |
| `e1_ecb_rates` | Airflow | `30 19 * * 1-5`, weekdays 19:30 | `load_rates` (ECB → `silver.fx_rate_daily`) |
| `e1_fdic_weekly` | Airflow | `0 3 * * 1`, Monday 03:00 | `refresh` → `load_financials` → `build_gold` |
| `e1_analytics_daily` | Airflow | `0 9 * * *`, 09:00 daily | `scheduled_recipes` (`de_assist.cli.scheduled_recipes`): the due Assist recipes into `analytics.*` ([section 19](#19-assist)) |
| `e1_p3_daily` | Databricks (`spark/e1_p3`) | 09:00 daily | Binance trades: download, bronze, silver, gold |
| `e1_p3_weekly_maintenance` | Databricks | Sunday 03:00 | OPTIMIZE, VACUUM (`ctl.p3_maintenance`) |
| `e1_p6_backup_nightly` | Databricks (`spark/e1_p6`) | 02:00 daily | Deep clone of every gold table, keep 7 (`gov.backup_log`) |
| `e1_p6_retention_weekly` | Databricks | Sunday 03:00 | Retention purge, dry run unless `retention_mode=--execute` (`gov.retention_run`) |
| `e1_p6_restore_drill_monthly` | Databricks | 04:00 on the 1st | Timed restore drill (`gov.restore_drill`) |
| `terraform-drift` | GitHub Actions | Monday 09:00 (05:00 UTC) | `terraform plan`, opens or updates a drift issue |
| `python -m streaming.ops.scheduler` | Long-running process | Slot guard every 60 s, consumer lag 30 s, latency 60 s, reconciliation 300 s | Writes the P4 `ctl.*` check tables |

Not scheduled anywhere yet: `engine reconcile-keys` (the module docstring says weekly) and the
P5 `engine match run`. Run them by hand or add a DAG (see the
[developer guide](developer-guide.md#7-adding-a-dag)).

How the DAG tasks report: every task callable returns a return code 0 to 4. Code 4 raises in
`e1.orchestration.registry.invoke`, so Airflow retries the task (3 retries by default, 2 minutes
apart, doubling). A task with `short_circuit_on_return_code: [3]` gets a quality gate: on code 3
the downstream tasks are skipped and `quality_gate_closed` alerts.

---

## 2. The morning check

Open the Inspector Overview (see the [Inspector user guide](inspector-user-guide.md)) on
**7 days**, then work down this list. Each line gives the SQL equivalent if the Inspector is
not running.

| Check | Healthy | Where | If not |
|---|---|---|---|
| Failed runs | 0 | Overview tile "Failed runs"; `SELECT run_id, pipeline_id, return_code FROM ctl.run WHERE return_code >= 3 AND started_at > now() - interval '1 day'` | Open the run report; [§6](#6-return-codes-and-what-to-do) |
| Running now | 0 outside the schedule | Tile "Running now"; `WHERE status = 'running'` | A run killed mid-way stays `running`; [troubleshooting](troubleshooting.md#runs-and-the-engine) |
| Open quarantine | Stable or falling | Tile "Open quarantine"; Quarantine screen | [§9](#9-quarantine-and-reprocessing) |
| Stale entities | 0 | Tile "Stale entities"; Freshness panel | Watermark not moving: the DAG didn't run, or every run returned 3 |
| Observation breaches | Explained | Breaches panel | Read the value against the band; small fixture days breach often |
| Backfills | None `running` for long | Backfills screen; `engine backfill list` | [§10](#10-backfills) |
| Airflow | All DAG runs green | Airflow UI (`docker compose -f docker-compose.airflow.yml up`) | Read the task log; the callable's return code is in it |

---

## 3. The life of one engine run

`engine run <pipeline.yaml>` is the full lifecycle for a Postgres-source pipeline (P1). It is
built in `de_core/engine/run.py`. API pipelines use a shorter path ([§14](#14-api-pipelines-cfpb-fdic-dld)).

```mermaid
sequenceDiagram
  autonumber
  participant CLI as engine run
  participant Lock as pipeline lock<br/>(own connection)
  participant Src as source (src)
  participant DB as warehouse
  CLI->>Lock: pg_try_advisory_lock('de_core.pipeline:<id>')
  alt lock held by another run
    CLI->>DB: ctl.run status skipped, code 2
  else lock taken
    CLI->>DB: config apply; open ctl.run (or resume the last failed one)
    CLI->>Src: 2. schema drift vs contract.yaml
    CLI->>Src: 3. extract every entity from one snapshot
    CLI->>DB: 3. append bronze + ctl.reconciliation (COMMIT)
    Note over DB: one transaction for steps 4-7
    CLI->>DB: 4. validate (quality rules, quarantine)
    CLI->>DB: 5. transform + MERGE into silver
    CLI->>DB: 6. gold step (P1: dims, facts, checks)
    CLI->>DB: 7. move ctl.watermark if every code is 0, 1 or 2 (COMMIT)
    CLI->>DB: 8. observations, close ctl.run
    CLI->>Lock: unlock
  end
```

| Step | What happens | Commits | On failure |
|---|---|---|---|
| 1. Lock and open | Takes the pipeline lock. Applies the config to `ctl`. Opens a `ctl.run` with the config hash, or resumes the latest failed engine run that landed bronze | Run row | Lock held → skipped run, code 2 |
| 2. Schema drift | Compares the live source tables with `contract.yaml` ([§13](#13-schema-drift)) | `schema_drift` step | Breaking change → code 4, nothing extracted |
| 3. Extract to bronze | Reads every entity from one `REPEATABLE READ` snapshot, in pages of 50,000, inside the window `(watermark − overlap, snapshot time]`. Appends to bronze in one transaction | Bronze, `extract_bronze` steps, `src`/`bronze` reconciliation, `params.extracted = true` | Nothing lands; code 4; the next run starts fresh |
| 4. Validate | Builds `stage.<entity>__src` from this run's bronze rows. Runs the `quality.yaml` source rules: fixes, dedup, quarantine, warn, fail; then the quarantine-share check | Inside the transform transaction | Rolls back with 5–7 |
| 5. Silver | Transforms each column, runs target rules, dedups by key (newest `_src_updated_at` first), MERGEs: newer change wins, unchanged rows are skipped | Inside | Rolls back |
| 6. Gold | The pipeline's registered gold step. P1: dimensions (SCD 1), then facts in a savepoint, then checks (FX rate present, gold reconciles with silver). Skipped when silver returned 3 | Inside | A failed P1 gold check rolls back only the facts and returns 3; an exception rolls back 4–7 |
| 7. Watermark | Writes each entity's window high end to `ctl.watermark`, only if every step returned 0, 1 or 2 | The transform transaction commits here | Not written on 3 or 4 |
| 8. Close | Measures observations (`ctl.observation`), merges `params.retries`, closes the run | Observations, run row | A failure here is recorded as `failed:observe` |

Two transactions carry the data: bronze commits on its own (bronze is the record of what was
read), and steps 4–7 commit together. So a failure in 4–7 leaves bronze in place and silver,
gold and the watermark untouched, and the next run can pick up from bronze ([§7](#7-retries-and-resume)).

What "window" means for P1: watermark load on `updated_at` with a 5-minute overlap. The first
run has no watermark and reads everything (`src.transaction[-inf, <snapshot time>]`). Later runs
re-read the last 5 minutes before the stored watermark; MERGE turns repeats into "unchanged".
The `district` entity is a full load and has no watermark.

---

## 4. Running P1 by hand, start to finish

Prerequisites: Postgres reachable through `E1BANK_DSN` (`make up` starts the compose database;
see [getting started](getting-started.md)), the repo installed (`make install`).

```bash
export E1BANK_DSN=postgresql://e1bank:e1bank@localhost:5432/e1bank
P=specs/E1-uae-bank/P1-core-banking-batch/pipeline.yaml

engine db upgrade                                   # migrations 0001-0004
engine replay init --data-dir tests/e1/replay/fixtures   # or the real Berka files
engine replay advance --days 30
engine config validate $P
engine config apply $P
```

Output:

```text
replay staged: {'district': 2, 'account': 3, 'client': 4, 'disposition': 4, 'standing_order': 2, 'transaction': 11, 'loan': 2, 'card': 1}
replayed 30 day(s): 2021-01-01 to 2021-01-30
e1_p1_core_banking: 8 entities, hash be1578b0b5c462554d71ff7f5f3ba826379c0d8c6dbcd86f1e7966dc8e8d942e
applied e1_p1_core_banking: 8 entities, 64 columns, 10 rules (hash be1578b0b5c4)
```

`engine replay status` shows where the replay clock is:

```text
replay date      2021-01-30
staged range     2021-01-01 to 2021-03-05
days remaining   34
transactions     8 of 11
```

Gold needs a CZK rate for every transaction day. Load ECB rates first. Offline, you can write a
synthetic ECB file with `e1.p1.ecb_synth.write_synthetic_ecb` (the Inspector demo does this):

```bash
python -c "from e1.p1.ecb_synth import write_synthetic_ecb; from datetime import date; \
from pathlib import Path; write_synthetic_ecb(Path('/tmp/ecb.csv'), date(2020,12,1), date(2021,12,31))"
engine fx bootstrap -p $P --csv /tmp/ecb.csv --start 2021-01-01 --end 2021-12-31
```

```text
run 2: 568 ECB observations, 1095 daily rows, inserted 1095, updated 0
```

Now the run:

```bash
engine run $P; echo "exit=$?"
```

```text
run 3 (incremental): return code 0
extract transaction      read         8
extract account          read         3
...
silver  district         staged         2
silver  account          staged         3
...
gold    19 steps, 359 rows
exit=0
```

Warnings such as `rule e1_p1_core_banking.D01a: fixed 1 rows of district (MISSING_VALUE)` go to
stderr; they are `fix` rules doing their job (Berka writes `?` for two missing district figures).

If you skip the FX step, the first run returns 3 with `gold:check` failed:
`no CZK rate in silver.fx_rate_daily for 2021-01-01, …`. Load the rates and run again: the next
`engine run` resumes that run and finishes it (`run 1 (incremental, resumed attempt 2): return code 0`).

---

## 5. Reading a run

Three places tell you what a run did, from quickest to most detailed:

1. **The CLI output**: run id, mode, return code, rows per entity, breached observations.
2. **The Inspector run report** (`/inspect/#/runs/<id>`): steps on a time line, rows per layer,
   quarantine by rule, observations against their bands, the bronze and quarantined rows.
3. **SQL on `ctl`**:

```sql
-- the run
SELECT run_id, status, return_code, rows_read, rows_written, rows_quarantined, params
FROM ctl.run WHERE run_id = 4;
-- the steps that were not plain successes
SELECT step_no, step, entity, status, return_code, rows, left(message, 200)
FROM ctl.step_log WHERE run_id = 4 AND (status <> 'succeeded' OR return_code > 0)
ORDER BY step_no;
```

Step names, in order, for an engine run: `lock`, `schema_drift`, `extract_bronze` per entity,
`rule:<rule_id>` per rule and entity, `validate` per entity, `silver_merge` per entity,
`gold:<file>` per gold step (or `gold` skipped), `gold:check` on a failed check, `watermark`,
`observe`, and `failed:<step>` when the run raised. The full list with messages is in the
[control schema reference](control-schema-reference.md#5-steps-ctlstep_log).

---

## 6. Return codes and what to do

| Code | You see | Usual cause | What to do |
|---|---|---|---|
| 0 | `return code 0` | Normal | Nothing |
| 1 | `return code 1`; quarantined rows > 0 | A few rows broke a quarantine rule, below the 1% threshold | Review the quarantine ([§9](#9-quarantine-and-reprocessing)). Nothing blocks |
| 2 | `return code 2` or `skipped (return code 2)` | No new rows, or another run held the pipeline lock | Nothing. If the source should have had data, check the replay clock or the source |
| 3, silver | `validate`/`silver_merge` failed, `gold` skipped: `silver breached its quality threshold: gold not written` | Quarantine share above 1%, or a `fail` rule broke | Read the quarantined rows. Fix the source or the rule, then plain `engine run`: a validation breach is never resumed, so it starts a new run ([§9.4](#94-getting-past-a-code-3)) |
| 3, gold | `gold:check` failed | P1 facts: a missing CZK rate, or gold does not reconcile with silver | Load the missing rates (`engine fx bootstrap`), then plain `engine run` (it resumes and finishes) |
| 4 | `engine run failed: <error>` on stderr (one line; `DE_DEBUG=1` for the traceback); `failed:<step>` row | An exception: source unreachable, breaking drift, SQL error, a config error | Read the message. Transient errors were already retried. Fix, then `engine run` (resumes if bronze had landed) |

`ctl.run.status` follows the code the same way for every command: 0 and 1 `succeeded`, 2
`skipped`, 3 and 4 `failed`. The CLI exits with the code; a usage error (missing DSN, bad option)
exits 64 instead, so a script can tell it from code 2.

What a breach does **not** do: observation breaches never change the code. They are warnings to
read.

Silver on code 3: the rows that passed are still MERGEd into silver (the code says the batch as a
whole failed its quality gate). Gold is not written and the watermark stays, so the next run reads
the same window again.

---

## 7. Retries and resume

### Retries inside a run

Steps 3 (extract) and 4–7 (the transform transaction) are wrapped in `de_core.errors.retry`
with `RetryPolicy(max_attempts=3, base_delay=1.0)`: up to 3 attempts, waiting about 1 s then
2 s (plus up to 10% jitter, capped at 60 s). Only **transient** errors are retried:

- `TimeoutError`, `ConnectionError`;
- psycopg `OperationalError`, `SerializationFailure`, `DeadlockDetected`;
- `TransientSourceError` (HTTP 429 and 5xx for API sources).

Everything else (a bad config, a breaking drift, a SQL syntax error, HTTP 4xx) fails at once.
The retry counts go to `ctl.run.params.retries`, for example `{"extract": 1}`, and each retry
logs `transient error, retrying`.

### Resume across runs

When an `engine run` fails **after** bronze landed, the next `engine run` of the same pipeline
does not open a new run. It resumes the failed one:

- same `run_id`, `params.attempts` + 1, `params.resumed_at` set, status back to `running`;
- no new extract: it reuses the run's bronze rows and the stored `params.windows`;
- steps 4–8 run again; `ctl.step_log` keeps the earlier attempt's rows and adds new ones,
  starting with `lock` / `resumed, attempt 2`.

A run is resumable when all of these hold: it is the pipeline's latest engine run that was not
skipped, its status is `failed` (codes 3 and 4), its mode is `incremental`, and
`params.extracted` is true. Backfill and rebuild runs are never resumed. A run that failed
before bronze landed (code 4 at `extract`) is not resumable; the next run starts fresh. Nor is
a run whose last attempt ended with code 3 because **validation** breached
(`params.breach = "validation"`): its bronze would breach again, so the next run leaves it
closed, prints `run N ended with return code 3 because validation breached: not resumed ...` and
starts a new run. A code 3 from gold (`params.breach = "gold"`) resumes as usual.

```text
$ engine run $P
run 1 (incremental, resumed attempt 2): return code 0
```

`--no-resume` starts a new run instead, whatever the last run's code.

### Retries in Airflow

Airflow retries a task only when the callable raises, which `invoke` does for code 4. The P1 task
`p1_engine` calls `engine run`'s function, so an Airflow retry after a code-4 failure is a resume.

---

## 8. Locks

**Pipeline lock.** `engine run` (and the P1 gold builds) hold a session advisory lock keyed
`de_core.pipeline:<pipeline_id>` for the whole run, on a separate connection. A second run
finds it taken and records a `skipped` run with code 2:

```text
$ engine run $P            # while another run of e1_p1_core_banking is going
pipeline locked; run skipped
another run holds the pipeline lock: skipped (return code 2)
```

The lock is released when the run ends or the process dies (the session closes), so it never
needs clearing by hand. To see who holds it:

```sql
SELECT pid, application_name, state, query_start
FROM pg_stat_activity WHERE application_name LIKE 'de_core.%';
```

The engine names its connections: `de_core.lock`, `de_core.engine`, `de_core.load`,
`de_core.silver`, `de_core.drift`, `de_core.keys`, `de_core.validate`, `de_core.reprocess`,
`de_core.backfill`.

**MERGE lock.** Every silver and gold load takes a transaction advisory lock per target table
(`de_core.merge:<schema.table>`, in sorted order) from building the stage to commit. Parallel
backfill intervals queue on it instead of corrupting the shared `stage.<entity>` table. Waits of
50 ms or more are logged as `waited for MERGE lock`.

**P5 matching** has its own lock (`e1/p5/lock.py`); a locked `engine match run` records a run
with `params.locked = true` and code 2.

---

## 9. Quarantine and reprocessing

### 9.1 What lands in quarantine

A row goes to `quarantine.<entity>` when it breaks a rule whose action is `quarantine`: a
`quality.yaml` source rule (for example P1 `T02` "amount is zero or more", reason
`NEGATIVE_AMOUNT`), a required column that came out null, a reference with
`on_missing: quarantine`, or an inline column rule. The row keeps its source columns and gets
`rule_id`, `reason`, `failed_rules`, `status = 'open'`, `run_id`. `warn` rules only count rows;
`fix` rules correct them; `fail` rules keep the rows but return 3.

Real example: two bad transactions inserted into `src`:

```text
 quarantine_id | trans_id | amount |  type  |        rule_id         |     reason      | status | run_id
---------------+----------+--------+--------+------------------------+-----------------+--------+--------
             1 |   900001 | -25.00 | PRIJEM | e1_p1_core_banking.T02 | NEGATIVE_AMOUNT | open   |      4
             2 |   900002 |  10.00 | XFER   | e1_p1_core_banking.T03 | UNKNOWN_TYPE    | open   |      4
```

### 9.2 The threshold

Each entity has `quarantine: {threshold: 0.01, on_breach: return_code_3}` (from `defaults`). The
quarantine share is quarantined rows ÷ (batch rows − duplicates dropped). Above 1% the entity
returns 3 (`on_breach: return_code_3` or `fail`; with `warn` it only logs). On a small day a
single bad row is above 1%: 2 of 11 rows is 18%, so run 4 above returned 3.

### 9.3 Reviewing

- Inspector: Quarantine screen (by rule, then rows), or the entity page's "Quarantine by rule".
- SQL:

```sql
SELECT rule_id, reason, count(*), min(quarantined_at)
FROM quarantine.transaction WHERE status = 'open' GROUP BY 1, 2;
```

For each rule, decide: is the source wrong (fix it at the source, the corrected row arrives on a
later run with a newer `updated_at`), is the rule wrong (change `quality.yaml`), or is the row
simply bad (discard it)?

### 9.4 Getting past a code 3

A run that breached in validation is not resumed (resuming would re-validate the same bad
bronze rows and return 3 again). After fixing the two rows at the source:

```text
$ engine run $P
run 4 ended with return code 3 because validation breached: not resumed (its bronze batch would breach again); it stays closed and a new run starts
run 5 (incremental): return code 0                           # new extract sees the fixed rows
```

So the order is:

1. Fix the cause: correct the source rows, or change the rule or threshold in `quality.yaml` /
   `pipeline.yaml`.
2. `engine run $P`. The new run reads the same window again (the watermark did not move), so it
   sees corrected rows and validates with the current rules. If the rows are still bad it
   returns 3 again, as another new run.
3. Deal with the old run's open quarantine rows with `engine reprocess` (below).

### 9.5 `engine reprocess`

Re-checks the **open** quarantine rows of one entity against the current rules (statistical and
unique rules are left out). Rows that now pass become `resolved` and are appended to the
entity's source stage `stage.<entity>__src`; rows that still fail stay `open` (their
`failed_rules` are refreshed) or, with `--discard`, become `discarded`. It opens its own
`ctl.run` (`params.mode = "reprocess"`) and writes one `reprocess` step.

```bash
engine reprocess -p $P -e transaction --rule T03            # only rows caught by T03
engine reprocess -p $P -e transaction --rule T02 --discard  # give up on rows that still fail
```

```text
run 6  checked 1  resolved 0  discarded 0  still open 1
run 7  checked 1  resolved 0  discarded 1  still open 0
```

`--rule` takes the short id (`T02`) or the full one (`e1_p1_core_banking.T02`) and matches rows
whose first rule or any failed rule is that one.

When rows were **resolved**, load them into silver from the stage:

```bash
engine silver -p $P -e transaction --from-stage --skip-drift-check
```

`--from-stage` skips rebuilding and re-validating the stage. The stage still holds the last
batch the silver load built, plus the resolved rows; MERGE makes the repeated rows "unchanged".

Reprocess works on engine-layout quarantine tables (P1). API pipelines (CFPB, FDIC, DLD)
quarantine tables have no `quarantine_id`; `engine reprocess` refuses them with a message and
exit 64, before opening a run. To retry those rows, fix the cause and reload the interval with
`engine pipeline entity … --start … --end …` ([§14](#14-api-pipelines-cfpb-fdic-dld)).

`engine validate` (or a resumed run) on a run id that was validated before replaces that run's
`open` quarantine rows instead of adding to them, and never re-inserts rows already `discarded`
or `resolved` for that run (matched on `_row_hash`). `ctl.run.rows_quarantined` is recomputed
from the quarantine tables each time, so it is the run's real count.

---

## 10. Backfills

Two different tools carry this name.

### 10.1 Engine backfill: one pipeline, one change window

```bash
engine run $P --from 2026-12-01T00:00:00+00:00 --to 2026-12-08T00:00:00+00:00
```

Reads rows whose watermark column falls in `(from, to]` (either end optional; `to` is capped at
the snapshot time), runs validate, silver and gold as usual, and **never moves the watermark**.
The run's `params.mode` is `backfill` and `params.backfill` holds the two timestamps. Use it to
reload a period after a fix without disturbing the incremental position. It cannot be combined
with `--rebuild-layer`.

### 10.2 Tracked backfill: a DAG over a date range

The full procedure is in the [backfill runbook](../e1/runbooks/backfill.md). In short:

```bash
engine backfill create --dag-id e1_berka_daily --from-date 2026-11-01 --to-date 2026-11-03 \
    --requested-by ops --notes "reload three days"
```

```text
backfill 1 registered
run it in Airflow: airflow backfill create --dag-id e1_berka_daily --from-date 2026-11-01 --to-date 2026-11-03 --max-active-runs 3
or locally:       engine backfill run 1 --task <module.callable>
```

Then run the intervals in Airflow (and record each outcome with `engine backfill record`), or
locally with `engine backfill run <id> --task <module.callable>`, which calls the DAG's callable
once per day with `interval_start`, `interval_end` and `dsn`, three at a time.

```bash
engine backfill record 1 --interval-start 2026-11-02T20:00:00+00:00 --return-code 4 --error "source timeout"
engine backfill status 1
```

```text
backfill 1 e1_berka_daily 2026-11-01..2026-11-03: partial (2/3 done, 1 failed, max 3 parallel, duplicate keys -)
  2026-10-31T20:00:00+00:00  succeeded    code 0
  2026-11-01T20:00:00+00:00  no_new_data  code 2
  2026-11-02T20:00:00+00:00  failed       code 4  source timeout
```

Intervals start at midnight Asia/Dubai, stored in UTC, so 1 November is
`2026-10-31T20:00:00+00:00`. Rerun only failed days with `--only-failed`, then prove the loads
were idempotent:

```bash
# for a CFPB backfill (id 12), with the DAG's own load callable
engine backfill run 12 --task e1.p2.cfpb.load_complaints --only-failed
engine backfill verify 12 --table silver.complaint:complaint_id --table gold.fact_complaint:complaint_id
```

`verify` prints `duplicate natural keys: 0` and exits 0, or exits 3 when any key repeats.

Notes:

- The DAG ids are the ones in `airflow/config/dags/`: `e1_berka_daily`, `e1_cfpb_daily`,
  `e1_dld_daily`, `e1_ecb_rates`, `e1_fdic_weekly`. (`e1_gold_daily` is asset-scheduled and
  not backfilled.)
- Airflow does not write `ctl.backfill_interval` itself yet: record its outcomes with
  `engine backfill record`.
- A Berka backfill replays one day per interval through `ctl.replay_interval`; an interval that
  was already replayed returns 2.

---

## 11. Rebuilds

| Command | Empties | Rebuilds from | Extracts | Watermark |
|---|---|---|---|---|
| `engine run $P --rebuild-layer gold` | The P1 fact tables and their `gold.facts_state` | silver (dimensions are refreshed too) | No | Unchanged |
| `engine run $P --rebuild-layer silver` | Every silver table of the pipeline | Every bronze run, oldest first (newer change wins), then gold | No | Unchanged |

A silver rebuild keeps soft-delete flags: keys flagged `is_deleted` (by reconcile-keys) are saved
first and flagged again afterwards; the `rebuild_silver` step reports `N delete flags carried
over`. Both rebuilds run inside the transform transaction, so a failure leaves the old tables in
place. Use a gold rebuild after changing gold SQL; a silver rebuild after changing a transform
or a column map. Rebuilds are possible because bronze is never changed.

---

## 12. Hard deletes: reconcile-keys

A watermark only sees rows that still exist, so a row deleted at the source would live on in
silver. `engine reconcile-keys` copies every current source key (after the source filter) into
`stage.<entity>__keys` and, per `merge.delete_mode`:

- `soft` (P1): sets `is_deleted = true` on silver rows whose key is gone and clears it on rows
  whose key came back;
- `hard`: deletes them;
- `none`: only counts them.

```bash
engine reconcile-keys -p $P
```

```text
run 8
transaction     source keys        11  silver        11  missing      0  deleted      0  revived      0  (soft)
account         source keys         3  silver         3  missing      0  deleted      0  revived      0  (soft)
...
```

Safety catch: when the source returns no keys at all while silver has rows, it refuses (it looks
like an outage, not a mass delete) and exits 4:

```text
reconcile-keys failed: card: source returned no keys while silver has 1 rows; refusing to delete everything (pass allow_empty to override)
```

If the source really is empty, pass `--allow-empty`. It runs in one transaction and records a
`ctl.run` (`params.mode = "reconcile_keys"`) with one `reconcile_keys` step per entity. Gold
picks up soft deletes on its next build.

---

## 13. Schema drift

`contract.yaml` next to the P1 `pipeline.yaml` lists every source table, column and type the
pipeline expects. Every `engine run` checks the live source against it before extracting; you
can also check on demand:

```bash
engine drift-check -p $P
```

```text
src.transaction: no change
src.account: no change
...
```

A breaking change exits 4 and the run loads nothing:

```text
breaking drift: source schema drift: src.loan: retyped duration smallint -> integer
```

The policy is `schema_drift` in `pipeline.yaml` (P1:
`{new_nullable_column: add_and_warn, dropped_or_retyped: fail}`):

| Change | Policy value | Effect |
|---|---|---|
| New source column | `add_and_warn` | Added to the bronze table, warned; not loaded to silver until mapped |
| | `warn` / `ignore` / `fail` | Warn only / nothing / stop with code 4 |
| Dropped column (in the contract) or changed type | `fail` | Stop with code 4 before any load |
| | `warn` | Warn and carry on |

To accept a change: update `contract.yaml` (and the column map in `pipeline.yaml` if the column is
used), apply the config, and run again. For API sources drift is tracked per JSON field in
`ctl.schema_snapshot` instead.

---

## 14. API pipelines (CFPB, FDIC, DLD)

API pipelines have no `engine run`. One entity load is:

```bash
engine pipeline entity specs/E1-uae-bank/P2-orchestration/cfpb/pipeline.yaml complaint \
    --mode api --start 2026-12-01T00:00:00+00:00 --end 2026-12-02T00:00:00+00:00
engine pipeline gold specs/E1-uae-bank/P2-orchestration/cfpb/pipeline.yaml
```

Each prints `run <id>: code <n>, landed <n>, merged <n>, quarantined <n>` and exits with the code.
In Airflow the same work is done by the callables in `e1/p2/` (`e1.p2.cfpb.load_complaints`,
`e1.p2.fdic.refresh`, `e1.p2.dld.load_dataset`, …).

What differs from the engine:

- The run writes `extract`, `silver` and (on error) `error` steps; no observations, no watermark
  row; each run reads its Airflow data interval.
- HTTP 429 and 5xx are retried per call, up to 4 attempts with exponential backoff, waiting at
  least what `Retry-After` asks (log line `retrying HTTP call`); other 4xx fail at once. Every
  call is logged in `ctl.api_extract` with its `retry_count`.
- A code-3 run is stored with `status = 'succeeded'` and `return_code = 3`.
- A bulk file is a snapshot older than the API data, so `--mode bulk` into a non-empty silver
  table is refused unless you pass `--allow-bulk-reload`.
- `engine pipeline gold` rebuilds from silver rows whose `_run_id` is newer than the last gold
  run's `params.silver_max_run_id`; with nothing newer it returns 2.

The guides for each source: [P2 orchestration and API sources](pipelines/p2-orchestration-and-api-sources.md).

---

## 15. Streaming checks (P4)

The streaming platform starts with
`docker compose -f docker-compose.yml -f docker-compose.stream.yml up -d`. Its operations checks
write to `ctl` tables ([control schema reference §13](control-schema-reference.md#13-p4-control-tables)):

```bash
python -m streaming.ops.scheduler            # every check on its interval, forever
python -m streaming.ops.scheduler --once     # one pass (cron, CI)
python -m streaming.slot_guard               # replication slots; exit 2 when critical
```

| Check | Healthy | Default threshold |
|---|---|---|
| Replication slots (`ctl.replication_slot`) | `level = 'ok'`, `active` | warn at 512 MB retained WAL, critical at 1,536 MB (`--warn-mb`, `--critical-mb`) |
| Consumer lag (`ctl.consumer_lag`) | `lag` near 0 and falling | |
| Latency L01 (`ctl.stream_latency_check`) | `breached = false` | `--target-ms` |
| Reconciliation (`ctl.stream_reconciliation`) | `balanced = true` | |
| Coinbase gaps (`ctl.coinbase_sequence_gap`) | No new rows | |

Replay dead letters with `python -m streaming.spark.dlq_replay` (dry run unless `--execute`).
Details: [P4 streaming and CDC](pipelines/p4-streaming-and-cdc.md).

---

## 16. Counterparty review queue (P5)

`engine match run` queues uncertain pairs in `ctl.match_review`. Work the queue:

```bash
engine match review list                       # open reviews, highest score first
engine match review accept <review_id> --reason "same LEI in GLEIF"
engine match review reject <review_id> --reason "different banks, similar names"
engine match review undo <review_id> --reason "accepted by mistake"
```

A reason is required. Decisions are kept in `ctl.match_decision` and applied on the next
`engine match run`; a reject splits the pair on that run. See
[P5 counterparty golden records](pipelines/p5-counterparty-golden-records.md).

---

## 17. Rollback and recovery

Pick the smallest action that undoes the fault. The release and Databricks restore steps are in
the [release and rollback runbook](../e1/runbooks/release_and_rollback.md).

| Fault | Action |
|---|---|
| A bad run loaded bad silver or gold (P1) | Fix the cause, then `engine run $P --rebuild-layer silver` (rebuilds silver and gold from bronze) or `--rebuild-layer gold` |
| A bad window | `engine run $P --from … --to …` after the fix (watermark untouched) |
| The watermark is wrong | Correct `ctl.watermark.last_value` in SQL (an ISO timestamp with time zone) while no run holds the lock; the next run reads from there |
| A bad migration | `engine db downgrade <previous revision>` (e.g. `0003`); every migration has a tested downgrade |
| Bad pipeline code | Check out the previous release tag and redeploy |
| A bad Databricks gold table | Restore from the nightly deep clone (`gov.backup_log`) or Delta time travel, then re-apply governance (runbook) |
| Bad infrastructure | Revert the `infra/` commit, `terraform apply` |

Recovery building blocks:

- **Bronze is immutable** (a trigger refuses UPDATE, DELETE, TRUNCATE), so silver and gold can
  always be rebuilt from it.
- **Silver keeps soft deletes** across rebuilds.
- **Databricks**: `python -m e1.recovery.cli backup|retention|drill --catalog <catalog>` run inside
  the P6 bundle jobs; the drill checks rows, checksum, RPO (≤ 1,440 minutes) and RTO (≤ 240).

---

## 18. Logs and alerts

- The `engine` CLI uses Python's standard logging: warnings (fix rules, warn rules, breaches,
  retries) go to stderr as plain text. `de_core.observe.setup_logging()` switches to one JSON
  line per record carrying `run_id`, `pipeline_id` and `step`, but the CLI does not call it;
  call it yourself in a wrapper if you ship logs.
- Airflow alerts: each DAG's `on_failure` hooks (`log`, `alert`, `ctl_run_failed`; default
  `log` and `alert`). Alerts are logged at ERROR as `ALERT {...}` and, when `E1_ALERT_WEBHOOK` is
  set, posted to that Slack or Teams webhook. A closed quality gate also alerts.
- The `alerts:` key in `pipeline.yaml` is parsed but not acted on yet (not built yet).

---

## 19. Assist

Assist (the [user guide](assist-user-guide.md)) reads the warehouse through `INSPECT_DSN` and
writes only two schemas through `ASSIST_DSN`: `assist` (conversations, analyses, their sources,
recipe runs) and `analytics` (one append-only mart per recipe). Its document index lives in
Qdrant and is derived from the repo, so it can always be rebuilt.

### 19.1 The ASSIST_DSN role

Create a role that can write the two schemas and nothing else. Run as the owner of the
database (the role that runs `engine db upgrade`, here `e1bank`), after the migrations (0005
to 0007):

```bash
export ASSIST_WRITER_PASSWORD=change-me
de-assist db grant-writer --role assist_writer                     # print the SQL
de-assist db grant-writer --role assist_writer --password-env ASSIST_WRITER_PASSWORD --execute
# role assist_writer: created, password set, granted write on assist and analytics in e1bank ...
```

`--execute` connects with `E1BANK_DSN` (or `--dsn`), creates the `LOGIN` role when it is missing
with the password from the named variable (never printed), sets that password when the role
exists, and applies these grants (`de_assist/db/grants.py`; a test keeps this block equal to it):

```sql
GRANT CONNECT ON DATABASE e1bank TO assist_writer;
GRANT USAGE, CREATE ON SCHEMA assist, analytics TO assist_writer;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA assist, analytics TO assist_writer;
GRANT USAGE, SELECT, UPDATE ON ALL SEQUENCES IN SCHEMA assist, analytics TO assist_writer;
ALTER DEFAULT PRIVILEGES FOR ROLE e1bank IN SCHEMA assist, analytics
  GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO assist_writer;
ALTER DEFAULT PRIVILEGES FOR ROLE e1bank IN SCHEMA assist, analytics
  GRANT USAGE, SELECT, UPDATE ON SEQUENCES TO assist_writer;
```

```bash
export ASSIST_DSN=postgresql://assist_writer:change-me@localhost:5432/e1bank
de-assist health          # store ok
```

- The statements are idempotent: run the command again after every migration (the Airflow
  compose does, in `airflow-init`).
- Sequence rights cover a later table with a serial key; today every key is an identity column.
- The role reads nothing outside the two schemas: `SELECT count(*) FROM ctl.run` as
  `assist_writer` fails with `permission denied for schema ctl`. Every read of `ctl`, `gold` and
  quarantine goes through `INSPECT_DSN` (point it at a read-only role, as for the Inspector).
- `ALTER DEFAULT PRIVILEGES FOR ROLE` must name the role that creates the tables (`--owner`,
  default the user of the DSN). If migrations run as another role, use that one, or run the
  command again after each migration. A missing grant shows as `permission denied for table
  <mart>` on the first run of a new recipe.
- `UPDATE` is for the run records (`running` → `succeeded` / `failed`, the analysis link, the
  reuse stamp); mart rows are never updated in place. `DELETE` is for pruning old runs (19.3).
- Unset, `ASSIST_DSN` falls back to `E1BANK_DSN` (the owner): fine locally, not in production.
- In the Airflow compose, `airflow-init` runs `engine db upgrade` and then this command with
  `ASSIST_WRITER_PASSWORD` (default `assist_writer`, set your own in `.env`), and
  `e1_analytics_daily` writes as `assist_writer` (`AIRFLOW_ASSIST_DSN` overrides the DSN). It
  reads through `INSPECT_DSN`, the compose database; point that at a read-only role in
  production. Started without `docker-compose.yml` there is no e1bank database and the step is
  skipped.

### 19.2 Reindex after the docs change

```bash
de-assist index                 # make assist-index; changed files only
de-assist index --dry-run       # what the corpus holds, nothing written
```

Run it after a merge that touches `docs/`, `README.md`, `specs/`, `contracts/` or
`airflow/config/dags/` (a deploy step, or a cron next to the morning check). Unchanged files are
skipped by content hash, so it is cheap; a full run also retires documents whose file was removed.
Use `--rebuild` only to start a fresh collection (a corrupted one, or to drop old inactive
versions); it switches the alias when every file succeeded. Changing the embedding model,
dimensions or chunking changes the collection name by itself: the next `de-assist index` fills
the new collection and the old one stays until you delete it in Qdrant. Exit 4 means a file
failed; the output names it, the others are indexed.

### 19.3 The recipe schedule

`e1_analytics_daily` (09:00 Asia/Dubai) runs `de-assist recipe run --scheduled`: each daily recipe
with no succeeded run (default params) run or re-checked in the last 20 hours, the weekly
`bank_quarter_movers` after 6.5 days; then it prunes old runs (below). Unpause it like the other
DAGs. Each run is a row in `assist.recipe_run`:

```sql
SELECT recipe, status, triggered_by, started_at, last_checked_at, reuse_count, rows_written,
       data_as_of, error
FROM assist.recipe_run
WHERE greatest(started_at, last_checked_at) >= now() - interval '2 days'
ORDER BY started_at DESC;
```

- A failed recipe returns 4 from the task, so Airflow retries (3 times, doubling from 2 minutes)
  and alerts; the retry runs only the recipes still due. The error is in `recipe_run.error`.
- On unchanged inputs a recipe is **reused**: no new run and no mart rows; the reused run gets
  `last_checked_at` (when the inputs were found unchanged) and `reuse_count` + 1, and the
  schedule counts from that check, so the recipe is not due again for its period.
- A load that lands after 09:00 reaches the marts the next day. To refresh now:
  `de-assist recipe run <recipe> --no-reuse` (default params), or trigger the DAG after waiting 20
  hours since the last run.
- A recipe whose computation changes gets a new `version`; old rows keep theirs, and "latest"
  per recipe and params is the newest succeeded run.
- Marts are append-only and grow by one run of rows per recipe per day the inputs change. The
  DAG's second task, `prune_recipe_runs` (after `scheduled_recipes` succeeded), deletes runs that
  started more than 90 days ago, that no analysis cites, and that are not the newest succeeded
  run of their recipe and params; failed runs that old go too. Mart rows go with their run
  (`ON DELETE CASCADE`). A run an analysis cites always stays: a mart source names its run. By
  hand, a dry run first:

```bash
de-assist recipes prune                         # older than 90 days; reports, deletes nothing
de-assist recipes prune --older-than-days 90 --execute
# runs started before 2026-09-24T09:10:17.404549+00:00: deleted 2 recipe runs, 9 mart rows
# (then the count per recipe: runs, failed, mart_rows; --json for the run ids)
```

### 19.4 Qdrant backup and restore

Qdrant holds only what `de-assist index` derives from the repo, plus the inactive old versions of
changed files. Stored analyses keep the passages they quoted (`assist.analysis_source.text`), so
losing Qdrant loses no history: recover with `de-assist index` (a new empty server) or
`de-assist index --rebuild`. To keep a copy anyway (it saves the embedding cost of a full
reindex on the default profile):

```bash
# a snapshot of the collection the alias points at (de-assist health shows "physical")
curl -s -X POST "$QDRANT_URL/collections/<physical>/snapshots"
curl -s "$QDRANT_URL/collections/<physical>/snapshots"                    # list, newest name
curl -s -o assist.snapshot "$QDRANT_URL/collections/<physical>/snapshots/<name>"
# restore into a server
curl -s -X POST "$QDRANT_URL/collections/<physical>/snapshots/upload?priority=snapshot" \
  -H "Content-Type: multipart/form-data" -F "snapshot=@assist.snapshot"
```

Searches go through the alias (`collection` in `de-assist health`), so point it at the restored
collection before the next `de-assist index` (which would otherwise start a new, empty one):

```bash
curl -s -X POST "$QDRANT_URL/collections/aliases" -H "Content-Type: application/json" \
  -d '{"actions": [{"create_alias": {"collection_name": "<physical>", "alias_name": "<collection>"}}]}'
de-assist health                 # index ... chunks=<n> documents=<n>
```

In compose, stopping `qdrant` and copying the `qdrantdata` volume works as
well. Add `-H "api-key: $QDRANT_API_KEY"` when the server has a key.

### 19.5 Cost control

Only the default profile costs money: OpenRouter for the planner and the answer (and the
condense call of a follow-up), OpenAI for embeddings. Every analysis stores its tokens and cost,
priced from `input_price_per_1m_tokens` / `output_price_per_1m_tokens` in `configs/assist.yaml`:

```sql
SELECT date_trunc('day', analysed_at) AS day, count(*) AS analyses,
       sum(tokens_in) AS tokens_in, sum(tokens_out) AS tokens_out, sum(cost_usd) AS usd
FROM assist.analysis GROUP BY 1 ORDER BY 1 DESC LIMIT 14;
```

What moves the cost, in `configs/assist.yaml`:

| Setting | Default | Effect |
|---|---|---|
| `answer.prompt_rows` | 50 | Rows per D / M item in the prompt: the main input cost |
| `retrieval.top_k`, `retrieval.max_context_tokens` | 8, 6000 | Passages and their total size in the prompt |
| `planner.max_steps` | 6 | Evidence items per question |
| `llm.max_output_tokens` | 2048 | Longest answer |
| `planner_llm` | unset (uses `llm`) | A cheaper model for planning |
| `embedding.cache` / `cache_dir` | on, `~/.cache/de_assist` | Document embeddings are paid once; keep the cache (the compose overlay keeps it in a volume) |

Questions with no qualifying evidence make no model call. Recipe runs and `queries run` never
call a model, and a reindex embeds only changed files. Set a spending limit on the OpenRouter key
as the hard stop; the offline profile costs nothing.
Model-written SQL (19.6), when on, adds one SQL-writing call per SQL step (two with the repair),
its prompt the schema context (about 5,000 tokens on the demo database); `sql.llm` can point it
at a cheaper model.

### 19.6 Model-written SQL

Off unless `ASSIST_FREE_SQL=true` ([user guide 16](assist-user-guide.md#16-model-written-sql)).
When on, a model's query runs through the same read connection as the named queries
(`INSPECT_DSN`), so what that role may read bounds what any such query can read, whatever the
validator lets through. Before turning it on:

- **The read role must not see `src`, `bronze` or `silver`**, nor `quarantine`, `assist` or `gov`
  unless you mean it to: those hold raw, unmasked rows. Give the Inspector's read role `SELECT`
  only on what `sql.allow` lists (by default `gold`, `analytics` and the ctl tables below), plus
  `ctl.column_map` and `ctl.pipeline_entity`, which the masking reads:

  ```sql
  CREATE ROLE inspect_reader LOGIN PASSWORD 'change-me';
  GRANT CONNECT ON DATABASE e1bank TO inspect_reader;
  GRANT USAGE ON SCHEMA ctl, gold, analytics TO inspect_reader;
  GRANT SELECT ON ALL TABLES IN SCHEMA gold, analytics TO inspect_reader;
  GRANT SELECT ON ctl.pipeline, ctl.pipeline_entity, ctl.column_map, ctl.run, ctl.step_log,
      ctl.watermark, ctl.reconciliation, ctl.observation TO inspect_reader;
  ALTER DEFAULT PRIVILEGES FOR ROLE e1bank IN SCHEMA gold, analytics
      GRANT SELECT ON TABLES TO inspect_reader;
  -- and nothing on src, bronze, silver, quarantine, assist, gov, stage
  ```

  (`GRANT SELECT ON ctl.match_metrics` too once P5 creates it.) The Inspector's own pages read
  bronze, silver and quarantine rows (masked); if you need those pages, run model-written SQL
  against an Inspector whose `INSPECT_DSN` is this narrower role, or leave the feature off.
- A table the role cannot `SELECT` is left out of the schema the model sees, so the validator
  refuses it ("does not exist or is not readable") before the database would.
- Every statement runs `READ ONLY` with the statement timeout (10 s) and at most `sql.limit`
  (500, at most 5000) rows. The statements are logged by Postgres like any other read (set
  `log_min_duration_statement` to see slow ones); the SQL of each answer is also stored in
  `assist.analysis_source.params.sql` and its attempts in the analysis trace:

  ```sql
  SELECT a.analysed_at, a.question, s.params->>'sql' AS sql
  FROM assist.analysis_source s JOIN assist.analysis a USING (analysis_id)
  WHERE s.name = 'free_sql' ORDER BY a.analysed_at DESC LIMIT 20;
  ```
- After a migration adds or drops tables, the schema context refreshes within
  `sql.schema_ttl_s` (600 s) or on a restart.
- Run `de-assist sql eval` after changing the SQL model or the `sql.v1` prompt (user guide 16.5).
