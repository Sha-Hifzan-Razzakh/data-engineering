# P3 treasury lakehouse: Databricks bundle

Epic 1, project P3. This bundle deploys three jobs to Databricks (Free Edition or Azure
Databricks): `e1_p3_daily` with five tasks, `download_and_verify` (PR-20) →
`bronze_autoloader` (PR-21) → `silver_trades` (PR-22) → `gold_market` (PR-23) → `optimize`
(PR-24); the weekly `e1_p3_weekly_maintenance`; and the manual `e1_p3_restore_table` (both
PR-24). All of them are implemented.

`silver_trades` stops the job before gold with exit code 3 (reconciliation) or 4 (drift), and
with exit code 2 when another P3 run is still `running` in `ctl.p3_run` (the concurrency
guard): any non-zero exit fails the task, so `gold_market` and `optimize` do not run.

## What the download task does

1. Plans files: yesterday's daily file per symbol (`mode=daily`), or one month per symbol
   (`mode=monthly_backfill`, `month=YYYY-MM`; empty month means every complete month from 2024-01).
2. Skips files already `verified` or `loaded` in `bronze.binance__ingest_log`, then applies the
   quota guard (`max_files`, 10 in dev, 25 in prod). Deferred files are fetched by the next run.
3. Downloads each ZIP and its `.CHECKSUM` from `data.binance.vision` with retries on 429/5xx.
4. Checksum gate: only a ZIP whose SHA-256 matches lands in
   `/Volumes/<catalog>/bronze/landing/binance/<symbol>/<period>/` (written to a temporary name,
   then renamed). Mismatches are logged as `CHECKSUM_MISMATCH`, absent checksums as
   `MISSING_CHECKSUM`; neither reaches the volume.
5. Records every file, its line count and time unit (`ms`, or `us` for 2025+ files) in the ingest log.

## Gold market task (PR-23)

`gold_market` runs after `silver_trades` and rebuilds only the trade dates silver wrote in the
same run (`--dates 2024-01-01,...` overrides that for a manual rebuild).

- `gold.ohlcv_minute`: one bar per symbol and minute. Open and close are the first and last
  trades by `trade_time_us`, then `trade_id`; plus high, low, volume, quote and taker-buy
  volume, count, VWAP and `close_aed`.
- `gold.symbol_daily`: daily OHLC from the bars, VWAP in USD and AED, trade count,
  buyer-maker share, minutes with trades, realised volatility over consecutive minute closes
  (daily and x sqrt(365)) and `trade_id` gaps.
- `gold.dim_symbol`: the configured symbols; first and last trade dates only ever widen.
- AED: `silver.fx_rate_daily` for USD on each date, USDT treated as USD. A missing table or
  date falls back to the 3.6725 peg, and the task log lists those dates.
- Writes use `replaceWhere` on `trade_date`, so a rerun gives the same rows.
- Rule G01: minute trade counts per symbol and day must equal silver; a mismatch exits with
  code 3 so `optimize` doesn't run on bad gold.
- Skew (ADR-020): adaptive query execution with skew-join handling is always on (`--skew-join
  false` turns it off for comparison). The trade-level daily aggregates, where BTCUSDT
  dominates the shuffle, run as a salted two-stage aggregate with `salt_buckets` (8; `0`
  turns it off). The volatility window runs on minute bars, at most 1,440 rows per symbol and
  day, so it needs no salting.

## Deploy

```bash
pip install build                        # the bundle builds the repo wheel
export DATABRICKS_HOST=https://<workspace-host>
export DATABRICKS_TOKEN=<personal-access-token>   # or `databricks auth login`
cd spark/e1_p3
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run e1_p3_daily -t dev --params mode=monthly_backfill,month=2024-01
```

Targets: `dev` (catalog `e1_bank_dev`, development mode pauses the schedule) and `prod`
(catalog `e1_bank_prod`, 09:00 Asia/Dubai). The job allows one run at a time and stops after
60 minutes.

## Storage maintenance (PR-24)

- **Daily `optimize` task** (after `gold_market`): sets the retention properties
  (`delta.deletedFileRetentionDuration = interval 7 days`, `delta.logRetentionDuration =
  interval 30 days`) and, on Databricks, `delta.targetFileSize = 128mb` with optimized writes.
  Only properties that differ are set. Then `OPTIMIZE ... WHERE trade_date >= <first touched
  date> ZORDER BY (symbol)` on `silver.trade`, `gold.ohlcv_minute` and `gold.symbol_daily`,
  and a plain `OPTIMIZE` on `gold.dim_symbol`. File counts and sizes before and after go to
  `ctl.p3_maintenance`; silver's also go to `ctl.p3_run.files_before/after_optimize`.
- **Weekly `e1_p3_weekly_maintenance` job** (Sunday 03:00 Asia/Dubai): `VACUUM ... RETAIN 168
  HOURS` on every P3 table, so time travel still reaches 7 days back. Retention below 168
  hours is refused unless `allow_below_minimum = "true"`. It then times the gold builds for
  the busiest symbol-day in silver and writes `ctl.p3_benchmark` (target 600 s).
- **Manual `e1_p3_restore_table` job:** time-travel restore. A dry run by default: it prints
  the table history and the `RESTORE TABLE ... TO VERSION AS OF` statement. Set `execute =
  "true"` with `version`, `timestamp` or `steps_back`.

## Open questions

- **Free Edition outbound access:** whether serverless compute on Free Edition can reach
  `data.binance.vision`. If it can't, download on a laptop with the same code
  (`e1.p3.landing`) and upload with `databricks fs cp <file> dbfs:/Volumes/<catalog>/bronze/landing/binance/...`.
- **Serverless environment spec:** `environment_version: "2"` and the wheel dependency path are
  written from the bundle docs; confirm with `databricks bundle validate` on first deploy.
- **Header row:** the task detects a header line if present; Binance trade CSVs are expected
  to have none (confirm on first pull).

## Tests

`tests/e1/p3/test_landing.py` covers URL building, checksum parsing, the tampered-ZIP rejection,
period choice, the quota guard, time-unit detection, retries, and that only verified files
reach the volume. No Spark or network needed: `PYTHONPATH=. pytest tests/e1/p3`.

`tests/e1/p3/test_gold.py` covers the gold arithmetic without Spark (volatility, VWAP, AED,
G01, replaceWhere predicate). `tests/e1/p3/test_gold_spark.py` runs on local Spark (the
`spark` workflow): OHLC on a hand-built minute, VWAP and volatility against a pure-Python
reference, rate vs peg, salted vs plain results, G01 returning 3, and idempotent reruns
(Delta).

`tests/e1/p3/test_maintenance.py` and `test_perf.py` cover the VACUUM guard, the OPTIMIZE,
VACUUM, RESTORE and property SQL, the 128-256 MB check, and plan parsing without Spark.
`tests/e1/p3/test_maintenance_spark.py` (Delta, `spark` workflow): OPTIMIZE cuts the file
count and records before/after, a one-symbol one-day query reads one partition, RESTORE
brings back the previous row count, VACUUM below 168 hours is refused without the flag,
properties apply once, and the busiest-day benchmark.
