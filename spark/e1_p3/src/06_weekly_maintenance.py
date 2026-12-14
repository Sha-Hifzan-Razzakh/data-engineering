# Databricks task: weekly maintenance (E1-PR-24).
# VACUUMs every P3 table with the configured retention (168 hours minimum unless
# --allow-below-minimum true), logs each run in ctl.p3_maintenance, then times the gold
# builds for the busiest symbol-day in silver and records the result in ctl.p3_benchmark.
from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Any

from e1.p3 import gold, maintenance, perf, silver

BUNDLE_DIR = Path(__file__).resolve().parent.parent
SQL_DIR = BUNDLE_DIR / "sql"
TABLES = (
    "bronze.binance__trades",
    "silver.trade",
    "quarantine.binance__trade",
    "gold.ohlcv_minute",
    "gold.symbol_daily",
    "gold.dim_symbol",
)


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="VACUUM P3 tables and run the benchmark")
    parser.add_argument("--catalog", default="e1_bank")
    parser.add_argument("--run-id", type=int, required=True)
    parser.add_argument("--retention-hours", type=int, default=maintenance.DEFAULT_RETENTION_HOURS)
    parser.add_argument("--allow-below-minimum", default="false")
    parser.add_argument("--benchmark", default="true")
    parser.add_argument("--symbols", default="")
    parser.add_argument("--salt-buckets", type=int, default=gold.DEFAULT_SALT_BUCKETS)
    return parser.parse_args(argv)


def run_sql_file(spark: Any, name: str, catalog: str) -> None:
    ddl = (SQL_DIR / name).read_text().replace("${catalog}", catalog)
    for statement in (s.strip() for s in ddl.split(";")):
        lines = [ln for ln in statement.splitlines() if not ln.strip().startswith("--")]
        if "\n".join(lines).strip():
            spark.sql("\n".join(lines))


def main(argv: list[str]) -> int:
    args = parse_args(argv)
    allow = args.allow_below_minimum.strip().lower() == "true"
    # Fail before touching any table if the retention would break time travel.
    maintenance.vacuum_guard(args.retention_hours, allow_below_minimum=allow)
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    cat = args.catalog
    run_sql_file(spark, "maintenance.sql", cat)
    records = []
    for name in TABLES:
        target = silver.Target(name=f"{cat}.{name}")
        if not target.exists(spark):
            print(f"WARNING {target.name} not found; skipped")
            continue
        rec = maintenance.vacuum(
            spark,
            target,
            run_id=args.run_id,
            retention_hours=args.retention_hours,
            allow_below_minimum=allow,
        )
        records.append(rec)
        print(f"VACUUM {name}: files {rec.files_before} -> {rec.files_after}")
    maintenance.record(spark, records, silver.Target(name=f"{cat}.ctl.p3_maintenance"))

    if args.benchmark.strip().lower() == "true":
        silver_target = silver.Target(name=f"{cat}.silver.trade")
        if silver_target.exists(spark):
            gold.configure_spark(spark)
            symbols = [s for s in args.symbols.split(",") if s]
            fx_name = f"{cat}.silver.fx_rate_daily"
            fx = spark.read.table(fx_name) if spark.catalog.tableExists(fx_name) else None
            result = perf.benchmark_busiest_day(
                spark,
                silver_target.read(spark),
                run_id=args.run_id,
                symbols=symbols,
                fx=fx,
                salt_buckets=args.salt_buckets,
            )
            if result is not None:
                perf.record_benchmark(spark, result, silver.Target(name=f"{cat}.ctl.p3_benchmark"))
                print(
                    f"benchmark {result.symbol} {result.trade_date} {result.trade_count} trades: "
                    f"{result.seconds:.1f}s (target {result.target_seconds}s, met={result.met})"
                )
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
