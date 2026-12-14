# Databricks task: gold_market (E1-PR-23).
# Rebuilds gold.ohlcv_minute and gold.symbol_daily for the trade dates silver touched in this
# run (replaceWhere, so reruns give the same rows), upserts gold.dim_symbol, and checks rule
# G01: minute trade counts per symbol and day must equal silver. A G01 mismatch exits with
# code 3. AED uses silver.fx_rate_daily for USD when the table exists, else the 3.6725 peg.
from __future__ import annotations

import argparse
import json
import sys
from datetime import date
from pathlib import Path
from typing import Any

from e1.p3 import gold, silver

BUNDLE_DIR = Path(__file__).resolve().parent.parent
SQL_DIR = BUNDLE_DIR / "sql"


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Rebuild gold market tables for touched dates")
    parser.add_argument("--catalog", default="e1_bank")
    parser.add_argument("--run-id", type=int, required=True, help="Databricks job run id")
    parser.add_argument("--symbols", default="")
    parser.add_argument(
        "--dates", default="", help="Comma list of YYYY-MM-DD to rebuild instead of this run's"
    )
    parser.add_argument(
        "--salt-buckets",
        type=int,
        default=gold.DEFAULT_SALT_BUCKETS,
        help="Salted two-stage daily aggregates; 0 turns salting off",
    )
    parser.add_argument(
        "--skew-join", default="true", help='"false" turns off AQE skew-join handling'
    )
    return parser.parse_args(argv)


def run_sql_file(spark: Any, name: str, catalog: str) -> None:
    ddl = (SQL_DIR / name).read_text().replace("${catalog}", catalog)
    for statement in (s.strip() for s in ddl.split(";")):
        lines = [ln for ln in statement.splitlines() if not ln.strip().startswith("--")]
        if "\n".join(lines).strip():
            spark.sql("\n".join(lines))


def fx_table(spark: Any, catalog: str) -> Any | None:
    name = f"{catalog}.silver.fx_rate_daily"
    if spark.catalog.tableExists(name):
        return spark.read.table(name)
    print(f"WARNING {name} not found; every date uses the {gold.USD_AED_PEG} AED/USD peg")
    return None


def main(argv: list[str]) -> int:
    args = parse_args(argv)
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    gold.configure_spark(spark, skew_join=args.skew_join.strip().lower() != "false")
    run_sql_file(spark, "gold_market.sql", args.catalog)

    cat = args.catalog
    symbols = [s for s in args.symbols.split(",") if s]
    silver_df = silver.Target(name=f"{cat}.silver.trade").read(spark)
    if args.dates:
        dates = [date.fromisoformat(d.strip()) for d in args.dates.split(",") if d.strip()]
    else:
        dates = gold.touched_dates(silver_df, args.run_id, symbols)
    result = gold.build_gold(
        spark,
        silver=silver_df,
        dates=dates,
        symbols=symbols,
        targets=gold.GoldTargets(
            ohlcv_minute=silver.Target(name=f"{cat}.gold.ohlcv_minute"),
            symbol_daily=silver.Target(name=f"{cat}.gold.symbol_daily"),
            dim_symbol=silver.Target(name=f"{cat}.gold.dim_symbol"),
        ),
        fx=fx_table(spark, cat),
        salt_buckets=args.salt_buckets,
    )
    for m in result.mismatches:
        print(f"G01 FAILED {m}")
    if result.peg_dates:
        print(f"WARNING peg fallback used for {len(result.peg_dates)} date(s)")
    print(f"run={args.run_id} {json.dumps(gold.summary(result))}")
    # 0 and 2 succeed; 3 (G01) fails the task so OPTIMIZE (PR-24) doesn't run on bad gold.
    return 0 if result.code <= gold.ReturnCode.NO_NEW_DATA else int(result.code)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
