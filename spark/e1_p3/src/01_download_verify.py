# Databricks task: download_and_verify (E1-PR-20).
# Downloads Binance spot trade ZIPs and their .CHECKSUM files, lets only verified files into
# the landing volume, and records every file in bronze.binance__ingest_log.
# Runs as a spark_python_task on serverless compute; the repo wheel provides e1.p3.landing.
from __future__ import annotations

import argparse
import os
import shutil
import sys
import tempfile
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import httpx

from e1.p3 import landing
from e1.p3.landing import FileStatus, TradeFile

SQL_DIR = Path(__file__).resolve().parent.parent / "sql"


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Download and verify Binance trade files")
    parser.add_argument("--catalog", default="e1_bank")
    parser.add_argument("--symbols", default=",".join(landing.DEFAULT_SYMBOLS))
    parser.add_argument("--mode", default="daily", choices=[m.value for m in landing.Mode])
    parser.add_argument("--month", default="", help="YYYY-MM for monthly_backfill (empty: all)")
    parser.add_argument("--max-files", type=int, default=10, help="quota guard per run")
    parser.add_argument("--today", default=None, help="override run date (YYYY-MM-DD)")
    return parser.parse_args(argv)


def ensure_tables(spark: Any, catalog: str) -> None:
    ddl = (SQL_DIR / "ingest_log.sql").read_text().replace("${catalog}", catalog)
    for statement in (s.strip() for s in ddl.split(";")):
        lines = [ln for ln in statement.splitlines() if not ln.strip().startswith("--")]
        if "\n".join(lines).strip():
            spark.sql("\n".join(lines))


def already_landed(spark: Any, catalog: str) -> set[str]:
    rows = spark.sql(
        f"SELECT file_name FROM {catalog}.bronze.binance__ingest_log "
        "WHERE status IN ('verified', 'loaded')"
    ).collect()
    return {r["file_name"] for r in rows}


def land_one(file: TradeFile, client: httpx.Client, root: str, tmp: Path) -> dict[str, Any] | None:
    """Download, verify and (if verified) place one file. None means not published yet."""
    payload = landing.download(file.url, client)
    if payload is None:
        print(f"skip {file.file_name}: not published")
        return None
    checksum = landing.download(file.checksum_url, client)
    local = tmp / file.file_name
    local.write_bytes(payload)
    result = landing.verify_zip(local, checksum.decode() if checksum is not None else None)
    row: dict[str, Any] = {
        "file_name": file.file_name,
        "symbol": file.symbol,
        "granularity": str(file.granularity),
        "period": file.period,
        "checksum_expected": result.checksum_expected,
        "checksum_actual": result.checksum_actual,
        "status": str(result.status),
        "line_count": None,
        "time_unit": None,
        "downloaded_at": datetime.now(UTC).replace(tzinfo=None),
        "loaded_run_id": None,
    }
    if result.status is FileStatus.VERIFIED:
        stats = landing.inspect_trades_zip(local)
        row["line_count"], row["time_unit"] = stats.line_count, stats.time_unit
        target_dir = Path(file.volume_dir(root))
        target_dir.mkdir(parents=True, exist_ok=True)
        staging = target_dir / f".{file.file_name}.tmp"
        shutil.copyfile(local, staging)
        os.replace(staging, target_dir / file.file_name)  # atomic within the volume folder
    else:
        print(f"REJECT {file.file_name}: {result.status}")
    local.unlink(missing_ok=True)
    return row


def record(spark: Any, catalog: str, rows: list[dict[str, Any]]) -> None:
    if not rows:
        return
    schema = (
        "file_name STRING, symbol STRING, granularity STRING, period STRING, "
        "checksum_expected STRING, checksum_actual STRING, status STRING, line_count BIGINT, "
        "time_unit STRING, downloaded_at TIMESTAMP, loaded_run_id BIGINT"
    )
    spark.createDataFrame(rows, schema=schema).createOrReplaceTempView("new_ingest_rows")
    spark.sql(
        f"""
        MERGE INTO {catalog}.bronze.binance__ingest_log AS t
        USING new_ingest_rows AS s ON t.file_name = s.file_name
        WHEN MATCHED AND t.status NOT IN ('verified', 'loaded') THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )


def main(argv: list[str]) -> int:
    args = parse_args(argv)
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    ensure_tables(spark, args.catalog)
    today = date.fromisoformat(args.today) if args.today else datetime.now(UTC).date()
    plan = landing.plan_files(
        landing.parse_symbols(args.symbols), args.mode, today, month=args.month or None
    )
    done = already_landed(spark, args.catalog)
    todo = [f for f in plan if f.file_name not in done]
    batch, deferred = landing.apply_quota(todo, args.max_files)
    print(
        f"planned={len(plan)} already_landed={len(plan) - len(todo)} "
        f"this_run={len(batch)} deferred={len(deferred)}"
    )

    root = landing.volume_root(args.catalog)
    rows: list[dict[str, Any]] = []
    with (
        tempfile.TemporaryDirectory() as tmp,
        httpx.Client(timeout=120, follow_redirects=True) as client,
    ):
        for file in batch:
            row = land_one(file, client, root, Path(tmp))
            if row is not None:
                rows.append(row)
    record(spark, args.catalog, rows)
    rejected = [r["file_name"] for r in rows if r["status"] != FileStatus.VERIFIED]
    # Rejected files are recorded, not fatal: the task succeeds and reports them, so later
    # tasks load what was verified (return code 1 in ctl.p3_run terms, set by PR-22).
    print(f"verified={len(rows) - len(rejected)} rejected={len(rejected)} {rejected}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
