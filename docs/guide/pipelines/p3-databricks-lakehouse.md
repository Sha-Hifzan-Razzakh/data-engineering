# P3: Databricks treasury lakehouse (Binance trades)

P3 is the treasury's market-data line. It downloads Binance spot trade files for five crypto
symbols, verifies each file against its published SHA-256 checksum, loads them with Auto
Loader into a Delta `bronze` table, cleans and deduplicates them into `silver.trade`, and
builds minute bars and daily statistics in `gold`, with prices also in AED. It runs as a
Databricks Asset Bundle on Databricks (Free Edition or Azure Databricks), with daily storage
maintenance, a weekly VACUUM and benchmark job, and a manual restore job. This guide covers the
bundle, every task, every table, the rules, how to deploy and test it, and what can go wrong.

## Contents

- [At a glance](#at-a-glance)
- [Data flow](#data-flow)
- [The bundle and its jobs](#the-bundle-and-its-jobs)
- [Tasks of `e1_p3_daily`](#tasks-of-e1_p3_daily)
- [Tables](#tables)
- [Rules and return codes](#rules-and-return-codes)
- [Maintenance, benchmark and restore](#maintenance-benchmark-and-restore)
- [Deploy and run](#deploy-and-run)
- [Run pieces locally](#run-pieces-locally)
- [Tests](#tests)
- [What can go wrong](#what-can-go-wrong)
- [Known limits](#known-limits)

## At a glance

| Item | Value |
| --- | --- |
| Bundle | [`spark/e1_p3/databricks.yml`](../../../spark/e1_p3/databricks.yml), bundle name `e1-p3-treasury-lakehouse` |
| Task scripts | [`spark/e1_p3/src/01_download_verify.py`](../../../spark/e1_p3/src/01_download_verify.py) to `07_restore_table.py` |
| Library code | [`e1/p3/`](../../../e1/p3/): `landing.py`, `bronze.py`, `silver.py`, `gold.py`, `maintenance.py`, `perf.py` |
| DDL | [`spark/e1_p3/sql/`](../../../spark/e1_p3/sql/): `ingest_log.sql`, `bronze_trades.sql`, `silver_trade.sql`, `gold_market.sql`, `maintenance.sql` (`${catalog}` is substituted at run time) |
| Source | `https://data.binance.vision/data/spot/{daily\|monthly}/trades/<SYMBOL>/<SYMBOL>-trades-<period>.zip` and its `.CHECKSUM` file |
| Symbols (default) | `BTCUSDT`, `ETHUSDT`, `BNBUSDT`, `SOLUSDT`, `XRPUSDT` |
| Catalogs | `e1_bank_dev` (target `dev`), `e1_bank_prod` (target `prod`); default variable `e1_bank` |
| Schedule | `e1_p3_daily` 09:00 Asia/Dubai (gold by 10:00); `e1_p3_weekly_maintenance` Sunday 03:00 |
| Run state | `ctl.p3_run` and friends, Delta tables in the same catalog (not the Postgres `ctl` schema) |
| Runs locally here | Only the pure-Python parts and their tests. Spark and Databricks parts were not run here. |

Delta, Auto Loader, `replaceWhere`, Z-order, VACUUM and time travel are explained in the
[glossary](../glossary.md).

## Data flow

```mermaid
flowchart LR
    bv["data.binance.vision<br/>ZIP + .CHECKSUM"] -->|"01 download_and_verify<br/>B01 checksum gate"| vol["Volume<br/>/Volumes/&lt;catalog&gt;/bronze/landing/binance/&lt;symbol&gt;/&lt;period&gt;/"]
    bv -.-> log["bronze.binance__ingest_log"]
    vol -->|"02 bronze_autoloader<br/>unzip + Auto Loader availableNow"| br["bronze.binance__trades<br/>(Delta, append-only)"]
    br -->|"03 silver_trades<br/>B02 S01 S03 DRIFT, S02 dedup"| sv["silver.trade"]
    br -.->|failed lines| q["quarantine.binance__trade"]
    fx["silver.fx_rate_daily (USD)<br/>from P1 via the P6 export"] --> gm
    sv -->|"04 gold_market<br/>replaceWhere touched dates, G01"| gm["gold.ohlcv_minute<br/>gold.symbol_daily<br/>gold.dim_symbol"]
    gm -->|"05 optimize"| opt["OPTIMIZE ... ZORDER BY (symbol)<br/>ctl.p3_maintenance"]
```

## The bundle and its jobs

| Job | Schedule | Concurrency / timeout | What it runs |
| --- | --- | --- | --- |
| `e1_p3_daily` | `0 0 9 * * ?` Asia/Dubai | 1 run at a time, stops after 3,600 s | `download_and_verify` → `bronze_autoloader` → `silver_trades` → `gold_market` → `optimize`; each task retried once after 2 minutes |
| `e1_p3_weekly_maintenance` | `0 0 3 ? * SUN` Asia/Dubai | 1, 3,600 s | `vacuum_and_benchmark` (`06_weekly_maintenance.py`) |
| `e1_p3_restore_table` | manual | 1 | `restore_table` (`07_restore_table.py`), dry run unless `execute = "true"` |

**Job parameters of `e1_p3_daily`:**

| Parameter | Default | Meaning |
| --- | --- | --- |
| `symbols` | `BTCUSDT,ETHUSDT,BNBUSDT,SOLUSDT,XRPUSDT` | Comma list; upper-cased, duplicates removed |
| `mode` | `daily` | `daily` (yesterday's daily file per symbol) or `monthly_backfill` |
| `month` | `""` | `YYYY-MM` for `monthly_backfill`; empty means every complete month from 2024-01 |
| `reprocess` | `"false"` | `"true"` makes silver re-check open quarantine rows instead of loading new bronze rows |

**Bundle variables:**

| Variable | Default | dev | prod |
| --- | --- | --- | --- |
| `catalog` | `e1_bank` | `e1_bank_dev` | `e1_bank_prod` |
| `max_files` | `"10"` | 10 | `"25"` |
| `salt_buckets` | `"8"` | 8 | 8 |
| `retention_hours` | `"168"` | 168 | 168 |

The `dev` target runs in development mode, which prefixes resource names and pauses
schedules. Every task installs the repo wheel (built by `python -m build --wheel` from the
repo root, packages `de_core` and `e1`) on serverless compute (`environment_version: "2"`).

## Tasks of `e1_p3_daily`

### 1. `download_and_verify` (`01_download_verify.py`)

Arguments: `--catalog`, `--symbols`, `--mode`, `--month`, `--max-files` (default 10),
`--today` (override the run date).

1. Plans files: yesterday's daily file per symbol, or one or more months per symbol.
2. Skips files already `verified` or `loaded` in `bronze.binance__ingest_log`, then applies
   the quota guard (`max_files`). Deferred files are fetched by the next run.
3. Downloads each ZIP and its `.CHECKSUM` with retries on 429, 5xx and transport errors.
4. **Checksum gate (B01).** Only a ZIP whose SHA-256 matches lands in the volume, written
   under a temporary name, then renamed. Mismatches are logged as `CHECKSUM_MISMATCH`, absent
   checksums as `MISSING_CHECKSUM`; neither reaches the volume.
5. Records every file with its line count and time unit (`ms`, or `us` for 2025+ files).

### 2. `bronze_autoloader` (`02_bronze_autoloader.py`)

Arguments: `--catalog`, `--run-id`. Unzips verified ZIPs to a CSV staging folder, reads new
CSVs with Auto Loader (`cloudFiles`, explicit schema, `availableNow` trigger), adds `symbol`,
`period`, `_source_ref`, `_run_id`, `_ingested_at`, `_ingest_date`, drops header lines, keeps
anything beyond the seven columns in `_rescued_data`, appends to `bronze.binance__trades`,
marks the files `loaded` in the ingest log and archives them. The Auto Loader checkpoint
remembers every file, so a rerun never loads a file twice. A warning is logged when any row
carries `_rescued_data` (schema drift).

### 3. `silver_trades` (`03_silver_trades.py`)

Arguments: `--catalog`, `--run-id`, `--mode` (`daily`, `monthly_backfill`, `reprocess`),
`--symbols`, `--reprocess` (`"true"` means mode `reprocess`), `--rules` (reprocess only: a
comma list of rule ids).

1. `classify` casts every bronze row of this run to silver types and tags the first rule it
   fails: B02, S01 or S03. A file that drifted (an extra column, or a non-numeric `time`) is
   kept out of silver entirely and fails the run with code 4.
2. Failing rows go to `quarantine.binance__trade` with status `open`.
3. `dedup` keeps the first row per `symbol` + `trade_id` (S02); `merge_into_silver` inserts
   rows silver does not hold. The existing row always wins, so loading a file twice changes
   nothing.
4. `reconcile_files` ties each file's `line_count` (ingest log) to bronze, then bronze to
   silver + quarantine + duplicates. Any gap returns code 3 before gold.
5. Observations per symbol in `ctl.p3_observation`: `freshness_hours` (max 48),
   `volume` (band ±50% around the 7-day median) and `trade_id_gaps` (S04, warn).
6. Totals go to `ctl.p3_run`. If another run is still `running` there, the task prints a
   message and stops without loading.

Time unit: values of `time` at or above 10^15 are microseconds; below are milliseconds and are
multiplied by 1,000. So 2024 (ms) and 2025 (us) files give the same clock time.

### 4. `gold_market` (`04_gold_market.py`)

Arguments: `--catalog`, `--run-id`, `--symbols`, `--dates` (comma list of `YYYY-MM-DD` to
rebuild instead of this run's), `--salt-buckets` (default 8; `0` turns salting off),
`--skew-join` (`"false"` turns off AQE skew-join handling).

1. Finds the `trade_date` values silver wrote in this run; only those are rebuilt.
2. Reads silver for those dates once (cached).
3. One AED-per-USD rate per date from `silver.fx_rate_daily` (`USD`); USDT is treated as USD.
   A missing table or date falls back to the 3.6725 peg and the dates are listed in the log.
4. `gold.ohlcv_minute`: open and close are the first and last trades by `trade_time_us`, then
   `trade_id` (`min_by` / `max_by`); high, low, volume, quote and taker-buy volume, count,
   VWAP, `close_aed`.
5. `gold.symbol_daily`: daily OHLC from the bars, VWAP in USD and AED, trade count,
   buyer-maker share, minutes with trades, realised volatility over consecutive minute closes
   (daily and x sqrt(365)), `trade_id` gaps. The trade-level aggregates run as a salted
   two-stage aggregate so BTCUSDT does not skew one shuffle partition (ADR-020).
6. Writes each table with `replaceWhere` on the touched dates, so a rerun gives the same rows.
   `gold.dim_symbol` is upserted; first and last trade dates only widen.
7. **G01:** minute trade counts per symbol and day must equal silver. A mismatch exits 3 so
   `optimize` does not run on bad gold.

### 5. `optimize` (`05_optimize.py`)

Arguments: `--catalog`, `--run-id`, `--symbols`, `--full` (`"true"` compacts whole tables).
Sets the table properties that differ (`delta.deletedFileRetentionDuration = interval 7
days`, `delta.logRetentionDuration = interval 30 days`; on Databricks also
`delta.targetFileSize = 128mb` and optimized writes), then runs
`OPTIMIZE ... WHERE trade_date >= <first touched date> ZORDER BY (symbol)` on `silver.trade`,
`gold.ohlcv_minute` and `gold.symbol_daily`, and a plain `OPTIMIZE` on `gold.dim_symbol`.
File counts and sizes before and after go to `ctl.p3_maintenance`; silver's also to
`ctl.p3_run.files_before_optimize` / `files_after_optimize`.

## Tables

All tables are Delta tables in `<catalog>`. Column comments are in the DDL files.

| Layer | Table | Key | Partitioned by | Written by |
| --- | --- | --- | --- | --- |
| Landing | Volume `bronze.landing` | | `<symbol>/<period>/` folders | task 1 |
| Landing log | `bronze.binance__ingest_log` | `file_name` | | tasks 1 and 2 |
| Bronze | `bronze.binance__trades` | (none, append-only) | `symbol`, `_ingest_date` | task 2 |
| Silver | `silver.trade` | `symbol`, `trade_id` | `trade_date` | task 3 |
| Quarantine | `quarantine.binance__trade` | `quarantine_id` | | task 3 |
| Gold | `gold.ohlcv_minute` | `symbol`, `minute_ts` | `trade_date` | task 4 |
| Gold | `gold.symbol_daily` | `symbol`, `trade_date` | `trade_date` | task 4 |
| Gold | `gold.dim_symbol` | `symbol` | | task 4 |
| Control | `ctl.p3_run` | `run_id` | | task 3 (and 5) |
| Control | `ctl.p3_observation` | `run_id`, `symbol`, `metric` | | task 3 |
| Control | `ctl.p3_reconciliation` | `run_id`, `file_name` | | task 3 |
| Control | `ctl.p3_maintenance` | | | tasks 5, 6, 7 |
| Control | `ctl.p3_benchmark` | | | task 6 |

Key columns:

| Table | Columns |
| --- | --- |
| `bronze.binance__ingest_log` | `file_name`, `symbol`, `granularity` (`monthly`, `daily`), `period`, `checksum_expected`, `checksum_actual`, `status` (`verified`, `CHECKSUM_MISMATCH`, `MISSING_CHECKSUM`, `loaded`), `line_count`, `time_unit`, `downloaded_at`, `loaded_run_id` |
| `bronze.binance__trades` | `trade_id`, `price` (text), `qty`, `quote_qty`, `time`, `is_buyer_maker`, `is_best_match`, `symbol`, `period`, `_source_ref`, `_source_line` (null), `_rescued_data`, `_run_id`, `_ingested_at`, `_ingest_date` |
| `silver.trade` | `symbol`, `trade_id`, `price` DECIMAL(20,8), `qty`, `quote_qty`, `trade_time_us`, `trade_ts`, `trade_date`, `is_buyer_maker`, `is_best_match`, `side` (`sell` when the buyer is maker, else `buy`), `_source_ref`, `_run_id`, `_ingested_at` |
| `quarantine.binance__trade` | `quarantine_id` (SHA-256 of `_source_ref` and `raw_line`), `raw_line`, `symbol`, `period`, `_source_ref`, `rule_id` (`B02`, `S01`, `S03`, `DRIFT`), `reason`, `status` (`open`, `resolved`, `discarded`), `run_id`, `resolved_run_id`, `quarantined_at` |
| `gold.ohlcv_minute` | `symbol`, `minute_ts`, `trade_date`, `open`, `high`, `low`, `close`, `volume`, `quote_volume`, `taker_buy_volume`, `trade_count`, `vwap`, `close_aed`, `rate_carried_forward` |
| `gold.symbol_daily` | `symbol`, `trade_date`, OHLC, `volume`, `quote_volume_usd`, `quote_volume_aed`, `vwap_usd`, `vwap_aed`, `trade_count`, `buyer_maker_share`, `minutes_with_trades`, `realised_volatility`, `realised_volatility_annual`, `trade_id_gaps`, `rate_carried_forward` |
| `gold.dim_symbol` | `symbol`, `base_asset`, `quote_asset`, `in_treasury_book`, `first_trade_date`, `last_trade_date` |
| `ctl.p3_run` | `run_id`, `mode`, `symbols`, `started_at`, `ended_at`, `status`, `return_code`, `files_loaded`, `rows_bronze`, `rows_silver`, `rows_quarantined`, `files_before_optimize`, `files_after_optimize`, `config_hash` (SHA-256 of `databricks.yml`) |
| `ctl.p3_reconciliation` | `run_id`, `file_name`, `line_count`, `bronze_rows`, `silver_rows`, `quarantined_rows`, `duplicate_rows`, `missing_in_silver`, `matches` |
| `ctl.p3_maintenance` | `run_id`, `table_name`, `operation` (`SET_PROPERTIES`, `OPTIMIZE`, `VACUUM`, `RESTORE`), `partition_filter`, `files_before/after`, `bytes_before/after`, `retention_hours`, `status`, `detail`, `started_at`, `ended_at` |
| `ctl.p3_benchmark` | `run_id`, `symbol`, `trade_date`, `trade_count`, `seconds`, `target_seconds` (600), `met`, `salt_buckets`, `measured_at` |

## Rules and return codes

| Rule | Layer | Check | Action |
| --- | --- | --- | --- |
| B01 | landing | ZIP SHA-256 equals the `.CHECKSUM` value | File never reaches the volume |
| B02 | silver | Every line has 7 well-formed fields | Quarantine |
| S01 | silver | `price` and `qty` above zero | Quarantine |
| S02 | silver | `symbol` + `trade_id` unique | Keep the first; counted as duplicate, not quarantined |
| S03 | silver | `trade_ts` inside the file's day or month | Quarantine |
| S04 | silver | `trade_id` gaps per symbol and day | Warn (`ctl.p3_observation`) |
| DRIFT | silver | Extra column or non-numeric `time` | Whole file fails, code 4 |
| G01 | gold | Minute counts sum to silver per symbol and day | Code 3 |

Return codes follow the shared 0 to 4 scale. In silver the highest wins: drift 4,
reconciliation gap 3, quarantine 1, nothing to do 2. A task exiting 3 or 4 stops the job, so
later tasks do not run. The one exception to "2 lets the job go on" is the concurrency guard:
when another P3 run is active, `silver_trades` exits 2 as a real process exit code, which
Databricks treats as a failed task, so `gold_market` and `optimize` are skipped as "upstream
failed" and the job run shows as failed. (An If/else condition task would let the run end
cleanly, but it needs a task value, and Databricks only lets notebooks set task values, not
Python script tasks.) The task's one retry, 2 minutes later, checks the guard again.

## Maintenance, benchmark and restore

- **Weekly** `06_weekly_maintenance.py` (`--retention-hours`, `--allow-below-minimum`,
  `--benchmark`, `--symbols`, `--salt-buckets`): `VACUUM ... RETAIN 168 HOURS` on every P3
  table, so time travel still reaches 7 days back. Retention below 168 hours is refused unless
  `allow_below_minimum = "true"`. Then it times the gold builds for the busiest symbol-day in
  silver (forced with `count()`, nothing written) and writes `ctl.p3_benchmark`; the target is
  600 seconds.
- **Restore** `07_restore_table.py` (`--table`, `--version`, `--timestamp`, `--steps-back`,
  `--execute`): a dry run by default. It prints the table history and the
  `RESTORE TABLE ... TO VERSION AS OF` statement. Set `execute = "true"` with `version`,
  `timestamp` or `steps_back` to run it. Each restore is logged in `ctl.p3_maintenance`.

## Deploy and run

Needs the Databricks CLI, a workspace and the `build` package. Not run here (no workspace or
CLI in this sandbox).

```bash
pip install build
export DATABRICKS_HOST=https://<workspace-host>
export DATABRICKS_TOKEN=<personal-access-token>      # or: databricks auth login
cd spark/e1_p3
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run e1_p3_daily -t dev --params mode=monthly_backfill,month=2024-01
databricks bundle run e1_p3_daily -t dev                                  # yesterday's files
databricks bundle run e1_p3_daily -t dev --params reprocess=true          # re-check quarantine
databricks bundle run e1_p3_restore_table -t dev --params table=silver.trade,steps_back=1
```

For prod: `databricks bundle deploy -t prod`; the schedule then runs at 09:00 Asia/Dubai.

AED rates come from `<catalog>.silver.fx_rate_daily`, which reaches Unity Catalog through the
P6 export and load ([P6 guide](p6-governance-and-serving.md#catalog-load-to-unity-catalog)).
Without it gold uses the peg and says so in the task log.

## Run pieces locally

The planning, checksum, arithmetic and SQL-building code is plain Python. For example, the
file plan for a daily run and the quota guard (real output):

```console
$ python -c "
from datetime import date
from e1.p3.landing import plan_files, apply_quota, volume_root
for f in plan_files(['btcusdt', 'ETHUSDT', 'SOLUSDT'], 'daily', date(2026, 12, 14)):
    print(f.file_name, f.url)
fetch, deferred = apply_quota(plan_files(['BTCUSDT', 'ETHUSDT'], 'monthly_backfill', date(2026, 12, 14)), 10)
print(len(fetch), 'to fetch,', len(deferred), 'deferred; first', fetch[0].file_name)
print(volume_root('e1_bank_dev'))"
BTCUSDT-trades-2026-12-13.zip https://data.binance.vision/data/spot/daily/trades/BTCUSDT/BTCUSDT-trades-2026-12-13.zip
ETHUSDT-trades-2026-12-13.zip https://data.binance.vision/data/spot/daily/trades/ETHUSDT/ETHUSDT-trades-2026-12-13.zip
SOLUSDT-trades-2026-12-13.zip https://data.binance.vision/data/spot/daily/trades/SOLUSDT/SOLUSDT-trades-2026-12-13.zip
10 to fetch, 60 deferred; first BTCUSDT-trades-2024-01.zip
/Volumes/e1_bank_dev/bronze/landing/binance
```

A monthly backfill without `month` plans every complete month since 2024-01 for every symbol;
the quota guard fetches 10 and defers the rest to later runs.

The Spark functions (`read_batch`, `load_batch`, `classify`, `build_gold`, `optimize`, ...)
accept a Delta path instead of a table name, so they run on a local Spark session with
`delta-spark` (`pip install -e ".[spark,dev]"`). Auto Loader itself exists only on Databricks;
`bronze.load_batch` is the batch stand-in used locally.

## Tests

| Test file | Covers | Needs | Ran here |
| --- | --- | --- | --- |
| `tests/e1/p3/test_landing.py` | URL building, checksum parsing, tampered-ZIP rejection, period choice, quota guard, time-unit detection, retries, only verified files reach the volume | nothing | Yes |
| `tests/e1/p3/test_bronze.py`, `test_silver.py`, `test_gold.py`, `test_maintenance.py`, `test_perf.py` | Path parsing, rules, volatility, VWAP, AED, G01, `replaceWhere` predicate, VACUUM guard, OPTIMIZE/VACUUM/RESTORE SQL, plan parsing | nothing | Yes |
| `tests/e1/p3/test_bronze_spark.py`, `test_silver_spark.py`, `test_gold_spark.py`, `test_maintenance_spark.py` | Header handling, rescued data, idempotent loads, quarantine and reprocess, OHLC, salted vs plain, G01 returning 3, OPTIMIZE cuts file count, partition pruning, RESTORE, VACUUM guard, benchmark | local Spark + Delta (marker `spark`) | No |

```console
$ pytest tests/e1/p3 -m "not spark"
75 passed, 30 deselected in 0.20s
```

The Spark tests run in the `spark` GitHub workflow (`pytest -m spark tests/e1/p3`). In this
sandbox they error at setup with `JAVA_GATEWAY_EXITED`: the Delta jars are fetched from Maven
Central, which the sandbox network blocks.

## What can go wrong

| Symptom | Cause | What to do |
| --- | --- | --- |
| A file stays out of the volume, ingest log status `CHECKSUM_MISMATCH` | Corrupt or tampered download | Nothing to clean; the next run retries the file because it is not `verified` |
| Ingest log status `MISSING_CHECKSUM` | Binance has not published the `.CHECKSUM` yet | The next run retries |
| Files keep being deferred | `max_files` quota (10 dev, 25 prod) | Expected during a backfill; raise `max_files` or run more often |
| `silver_trades` exits 4 | A file drifted (extra column or non-numeric `time`) | Inspect `_rescued_data` in bronze for that `_source_ref`; adjust the schema or quarantine the file |
| `silver_trades` exits 3 | `ctl.p3_reconciliation.matches = false`: lines, bronze and silver + quarantine + duplicates disagree | Check `missing_in_silver` per file before running gold |
| `gold_market` exits 3 | G01: minute counts do not sum to silver | Rebuild the dates with `--dates`; look for late silver writes |
| Gold AED values use 3.6725 exactly | `silver.fx_rate_daily` missing in the catalog, or no USD row for the date | Load P1 silver through the P6 export, then rebuild with `--dates` |
| VACUUM refused below 168 hours | The guard keeps 7 days of time travel | Only for a supervised clean-up: `allow_below_minimum = "true"` |
| `silver_trades` prints `another P3 run is active; exiting with code 2` and does nothing | Another row in `ctl.p3_run` has status `running` (a live run, or a crashed one never closed) | The task exits 2 and fails on purpose, so `gold_market` and `optimize` do not run; its retry checks again after 2 minutes. Wait for the other run, or set a stale row's status to `failed`, then repair or rerun the job |

## Known limits

- **Free Edition outbound access** is unconfirmed: serverless compute may not reach
  `data.binance.vision`. The fallback is to download with the same code (`e1.p3.landing`) on a
  laptop and upload with `databricks fs cp <file> dbfs:/Volumes/<catalog>/bronze/landing/binance/...`.
- `environment_version: "2"` and the wheel dependency path were written from the bundle
  docs and need `databricks bundle validate` on first deploy.
- Header rows: the task detects one if present; Binance trade CSVs are expected to have none.
- Task duration is measured as the wall-clock time of the gold builds (job-level proxy), not
  per Spark task.
- `e1/p3/landing.py` keeps its own small download retry; its docstring says it will switch to
  `de_core.errors.retry` once that lands (it has).
- The opening lines of [`spark/e1_p3/README.md`](../../../spark/e1_p3/README.md) still describe
  only the first task as implemented; all five tasks are implemented.
