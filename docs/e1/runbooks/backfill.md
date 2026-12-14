# Runbook: backfilling an E1 DAG

Use this to reload a date range for one of the daily E1 DAGs (`e1_berka_daily`,
`e1_cfpb_daily`, `e1_fdic_weekly`, `e1_dld_daily`, `e1_ecb_rates`). A backfill runs one DAG run
per day, three days at a time, and must leave no duplicate natural keys. ADR-009 (idempotent
loads), ADR-011 (return codes) and ADR-015 (backfills and concurrency) are the decisions
behind it.

## How it stays correct with three intervals in parallel

- **Each interval is idempotent.** Bronze appends with the interval on every row, and silver
  and gold load through `MERGE` on the natural key, so rerunning a day replaces it.
- **MERGEs on one table never interleave.** Every silver and gold load first takes a
  table-level lock (`de_core.state.locks.lock_tables`): a Postgres transaction advisory lock
  keyed `de_core.merge:<schema.table>`. It is held from the stage build to the commit, because
  `stage.<entity>` is a shared table that a second interval would otherwise truncate under the
  first. Bronze landing takes the same lock per bronze table. Locks are taken in sorted order,
  so two loads cannot deadlock, and they release on commit or rollback, so a killed task never
  leaves one behind. Waits of 50 ms or more are logged as `waited for MERGE lock`.
- **P1 gold has one writer at a time.** The gold callables and `engine run` take the P1
  pipeline lock; if it is held, the task returns 2 and the next asset event retries.

The extract and transform steps still run in parallel; only each table's write is one at a
time.

## 1. Register the backfill

```bash
engine backfill create --dag-id e1_cfpb_daily --from-date 2026-09-01 --to-date 2026-09-30 \
    --requested-by "$USER" --notes "reload after CFPB schema fix"
```

This writes one `ctl.backfill` row and one `ctl.backfill_interval` row per day (midnight to
midnight Asia/Dubai, stored in UTC), all `pending`. It prints the backfill id and the Airflow
command to run.

## 2. Run it in Airflow

```bash
airflow backfill create --dag-id e1_cfpb_daily \
    --from-date 2026-09-01 --to-date 2026-09-30 --max-active-runs 3
```

- `--max-active-runs 3` is the agreed limit: three intervals at once. Do not raise it without
  checking the source's rate limits (the CFPB and FDIC pools still apply per task).
- Add `--reprocess-behavior failed` to rerun only days whose last run failed, or
  `--reprocess-behavior completed` to rerun every day.
- `--dry-run` lists the runs it would create.

The gold DAG `e1_gold_daily` has no data interval: it runs on the assets `e1/silver/berka` and
`e1/silver/fx_rate_daily`, so it is not backfilled itself. After a Berka or ECB backfill, let
the asset events run it, or trigger it once with `airflow dags trigger e1_gold_daily`. The fact
build is incremental, so extra runs return 2 and change nothing.

### Running intervals without Airflow

For a local or CI reload, the engine can run the intervals itself through the same callable the
DAG uses, three at a time:

```bash
engine backfill run 12 --task e1.p2.cfpb.load_complaints
```

The callable gets `interval_start` and `interval_end` as ISO strings, as in the DAG, and the
target DSN. Each outcome is recorded in `ctl.backfill_interval`.

## 3. How `ctl.backfill` tracks it

| Table | One row per | Key columns |
|---|---|---|
| `ctl.backfill` | backfill | `status`, `intervals_total`, `intervals_succeeded`, `intervals_failed`, `duplicate_keys`, `requested_by`, `notes` |
| `ctl.backfill_interval` | day of the range | `status`, `return_code`, `attempts`, `started_at`, `finished_at`, `error` |

Interval status follows the task's return code: 0 and 1 are `succeeded`, 2 is `no_new_data`
(done, nothing to load), 3 and 4 are `failed`, and an exception is `failed` with its message in
`error`. The backfill is `planned`, then `running`, and ends `succeeded` (no failures),
`partial` (some failed) or `failed` (all failed). The counters are recomputed from the interval
rows on every update, under a row lock on the backfill, so parallel intervals never lose a count.

For intervals run by Airflow, record each outcome (or have the on-call script do it from the
task's return code):

```bash
engine backfill record 12 --interval-start 2026-09-03T20:00:00+00:00 --return-code 0
```

Check progress:

```bash
engine backfill status 12          # every interval; failed ones are the rerun list
engine backfill list --dag-id e1_cfpb_daily
```

## 4. Rerun failed intervals

1. Run `engine backfill status <id>` and read the `error` and `return_code` of each failed day.
2. Fix the cause. A code 3 means a quality threshold was breached: read the quarantine and the
   step log for that run first, because a rerun with the same data fails the same way.
3. Rerun only the failed days:
   - Airflow: `airflow backfill create ... --reprocess-behavior failed --max-active-runs 3`,
     then `engine backfill record` for each rerun day.
   - Engine: `engine backfill run <id> --task <module.callable> --only-failed`.

`attempts` goes up on each rerun. Days that already succeeded are not touched.

## 5. Prove there are no duplicates

```bash
engine backfill verify 12 --table silver.complaint:complaint_id --table gold.fact_complaint:complaint_id
engine backfill verify 13 --table silver.transaction:trans_id --table gold.fact_transaction:trans_id
```

`verify` counts natural keys that appear more than once in each table, stores the total in
`ctl.backfill.duplicate_keys` and exits 3 if it is not 0. A non-zero count means a load is not
idempotent: stop and raise it before any further backfill.

## Return codes

| Code | Name | Meaning in a backfill | Action |
|---|---|---|---|
| 0 | `SUCCESS` | Interval loaded | None |
| 1 | `SUCCESS_WITH_QUARANTINE` | Loaded; some rows quarantined | Review the quarantine; counts as done |
| 2 | `NO_NEW_DATA` | Nothing to load, or the gold lock was held | None; counts as done |
| 3 | `QUALITY_THRESHOLD_BREACHED` | Quality gate closed; downstream tasks skipped | Investigate, fix, rerun the day |
| 4 | `FAILURE` | The task failed (or raised) | Read `error`, fix, rerun the day |

`engine backfill run` exits 4 if any interval failed, and `engine backfill verify` exits 3 if it
found duplicates.

## Known limits

- Airflow does not yet write `ctl.backfill_interval` by itself: record its outcomes with
  `engine backfill record` (a follow-up adds this to the DAG factory).
- `ctl.backfill` is created by the engine on first use (idempotent DDL), not by an Alembic
  revision.
