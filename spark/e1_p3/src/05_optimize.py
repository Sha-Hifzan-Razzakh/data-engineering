# Databricks task: optimize (E1-PR-24), run step 6 of the P3 spec.
# For the trade dates silver touched in this run: sets the retention and file-size table
# properties (only what differs), compacts the touched partitions with OPTIMIZE ... WHERE
# trade_date >= <first touched> ZORDER BY (symbol), records file counts before and after in
# ctl.p3_maintenance, and writes silver's counts to ctl.p3_run (files_before/after_optimize).
from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Any

from e1.p3 import gold, maintenance, silver

BUNDLE_DIR = Path(__file__).resolve().parent.parent
SQL_DIR = BUNDLE_DIR / "sql"
PARTITIONED = ("silver.trade", "gold.ohlcv_minute", "gold.symbol_daily")
UNPARTITIONED = ("gold.dim_symbol",)


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Compact the partitions this run touched")
    parser.add_argument("--catalog", default="e1_bank")
    parser.add_argument("--run-id", type=int, required=True, help="Databricks job run id")
    parser.add_argument("--symbols", default="")
    parser.add_argument("--full", default="false", help='"true" compacts whole tables')
    return parser.parse_args(argv)


def run_sql_file(spark: Any, name: str, catalog: str) -> None:
    ddl = (SQL_DIR / name).read_text().replace("${catalog}", catalog)
    for statement in (s.strip() for s in ddl.split(";")):
        lines = [ln for ln in statement.splitlines() if not ln.strip().startswith("--")]
        if "\n".join(lines).strip():
            spark.sql("\n".join(lines))


def main(argv: list[str]) -> int:
    args = parse_args(argv)
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    cat = args.catalog
    run_sql_file(spark, "maintenance.sql", cat)
    symbols = [s for s in args.symbols.split(",") if s]
    silver_target = silver.Target(name=f"{cat}.silver.trade")
    dates = gold.touched_dates(silver_target.read(spark), args.run_id, symbols)
    full = args.full.strip().lower() == "true"
    if not dates and not full:
        print(f"run={args.run_id} nothing touched; OPTIMIZE skipped")
        return 0
    since = None if full else min(dates)

    records: list[maintenance.MaintenanceRecord] = []
    silver_rec: maintenance.MaintenanceRecord | None = None
    for name in (*PARTITIONED, *UNPARTITIONED):
        target = silver.Target(name=f"{cat}.{name}")
        if not target.exists(spark):
            print(f"WARNING {target.name} not found; skipped")
            continue
        records.append(maintenance.apply_properties(spark, target, run_id=args.run_id))
        partitioned = name in PARTITIONED
        rec = maintenance.optimize(
            spark,
            target,
            run_id=args.run_id,
            since=since if partitioned else None,
            zorder=maintenance.ZORDER_COLUMNS if partitioned else (),
        )
        records.append(rec)
        print(f"{name}: files {rec.files_before} -> {rec.files_after} ({rec.detail})")
        if name == "silver.trade":
            silver_rec = rec

    maintenance.record(spark, records, silver.Target(name=f"{cat}.ctl.p3_maintenance"))
    if silver_rec is not None:
        before, after = int(silver_rec.files_before or 0), int(silver_rec.files_after or 0)
        spark.sql(
            f"UPDATE {cat}.ctl.p3_run SET files_before_optimize = {before},"
            f" files_after_optimize = {after} WHERE run_id = {int(args.run_id)}"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
