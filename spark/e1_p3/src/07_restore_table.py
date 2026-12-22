# Databricks task: restore a P3 table to an earlier version (E1-PR-24). Manual job only.
# Dry run by default: prints the table history and the RESTORE statement it would run.
# Pass --execute true with --version or --timestamp, or --steps-back alone (default 1).
from __future__ import annotations

import argparse
import sys

from e1.p3 import maintenance, silver


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Restore a Delta table (time travel)")
    parser.add_argument("--catalog", default="e1_bank")
    parser.add_argument("--run-id", type=int, required=True)
    parser.add_argument("--table", required=True, help="schema.table, e.g. silver.trade")
    parser.add_argument("--version", default="")
    parser.add_argument("--timestamp", default="")
    parser.add_argument("--steps-back", default="")
    parser.add_argument("--execute", default="false")
    return parser.parse_args(argv)


def main(argv: list[str]) -> int:
    args = parse_args(argv)
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    target = silver.Target(name=f"{args.catalog}.{args.table}")
    explicit = bool(args.version or args.timestamp)  # an explicit target wins over steps_back
    rec, hist = maintenance.restore(
        spark,
        target,
        run_id=args.run_id,
        version=int(args.version) if args.version else None,
        timestamp=args.timestamp or None,
        steps_back=int(args.steps_back) if args.steps_back and not explicit else None,
        execute=args.execute.strip().lower() == "true",
    )
    for h in hist:
        print(f"v{h.version} {h.timestamp} {h.operation}")
    print(f"{rec.status}: {rec.detail}")
    maintenance.record(spark, [rec], silver.Target(name=f"{args.catalog}.ctl.p3_maintenance"))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
