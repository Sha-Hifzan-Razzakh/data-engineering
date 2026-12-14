# Databricks task: silver_trades (E1-PR-22).
# Casts this run's bronze rows to silver types, quarantines rows failing B02/S01/S03 (and
# whole files that drifted), keeps the first row per symbol + trade_id, MERGEs into
# silver.trade, reconciles every file against the ingest log, records health checks, and
# writes the run's totals to ctl.p3_run. Exit code 3 or 4 stops the job before gold.
# Exit code 2 when another P3 run is active (concurrency guard): the task fails on purpose so
# gold_market and optimize don't run. Python script tasks can't set the task values an
# If/else condition task would need, so a non-zero exit is the only way to stop them.
# mode=reprocess re-validates open quarantine rows instead of loading new bronze rows.
from __future__ import annotations

import argparse
import hashlib
import sys
from collections import defaultdict
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from e1.p3 import silver

BUNDLE_DIR = Path(__file__).resolve().parent.parent
SQL_DIR = BUNDLE_DIR / "sql"


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Load this run's bronze trades into silver")
    parser.add_argument("--catalog", default="e1_bank")
    parser.add_argument("--run-id", type=int, required=True, help="Databricks job run id")
    parser.add_argument(
        "--mode", default="daily", choices=["daily", "monthly_backfill", "reprocess"]
    )
    parser.add_argument("--symbols", default="")
    parser.add_argument("--reprocess", default="false", help='"true" runs mode=reprocess')
    parser.add_argument("--rules", default="", help="reprocess only: comma list of rule ids")
    args = parser.parse_args(argv)
    if args.reprocess.strip().lower() == "true":
        args.mode = "reprocess"
    return args


def run_sql_file(spark: Any, name: str, catalog: str) -> None:
    ddl = (SQL_DIR / name).read_text().replace("${catalog}", catalog)
    for statement in (s.strip() for s in ddl.split(";")):
        lines = [ln for ln in statement.splitlines() if not ln.strip().startswith("--")]
        if "\n".join(lines).strip():
            spark.sql("\n".join(lines))


def config_hash() -> str:
    path = BUNDLE_DIR / "databricks.yml"
    return hashlib.sha256(path.read_bytes()).hexdigest() if path.exists() else "unknown"


def other_run_active(spark: Any, catalog: str, run_id: int) -> bool:
    rows = spark.sql(
        f"SELECT count(*) AS n FROM {catalog}.ctl.p3_run "
        f"WHERE status = 'running' AND run_id <> {run_id}"
    ).collect()
    return bool(rows[0]["n"])


def start_run(spark: Any, catalog: str, args: argparse.Namespace) -> None:
    spark.sql(
        f"""
        MERGE INTO {catalog}.ctl.p3_run AS t
        USING (SELECT {args.run_id} AS run_id) AS s ON t.run_id = s.run_id
        WHEN NOT MATCHED THEN INSERT (run_id, mode, symbols, started_at, status, files_loaded,
            rows_bronze, rows_silver, rows_quarantined, config_hash)
          VALUES ({args.run_id}, '{args.mode}', '{args.symbols}', current_timestamp(),
            'running', 0, 0, 0, 0, '{config_hash()}')
        """
    )


def finish_run(spark: Any, catalog: str, run_id: int, code: int, totals: dict[str, int]) -> None:
    status = {0: "succeeded", 1: "succeeded", 2: "skipped"}.get(int(code), "failed")
    spark.sql(
        f"""
        UPDATE {catalog}.ctl.p3_run SET
          ended_at = current_timestamp(), status = '{status}', return_code = {code},
          files_loaded = {totals.get("files", 0)}, rows_bronze = {totals.get("bronze", 0)},
          rows_silver = {totals.get("silver", 0)},
          rows_quarantined = {totals.get("quarantined", 0)}
        WHERE run_id = {run_id}
        """
    )


def volume_history(spark: Any, catalog: str, run_id: int) -> dict[str, list[float]]:
    rows = spark.sql(
        f"SELECT symbol, value FROM {catalog}.ctl.p3_observation "
        f"WHERE metric = 'volume' AND run_id < {run_id} ORDER BY run_id"
    ).collect()
    history: dict[str, list[float]] = defaultdict(list)
    for r in rows:
        history[str(r["symbol"])].append(float(r["value"]))
    return history


def line_counts(spark: Any, catalog: str, run_id: int) -> dict[str, int | None]:
    rows = spark.sql(
        f"SELECT file_name, line_count FROM {catalog}.bronze.binance__ingest_log "
        f"WHERE loaded_run_id = {run_id}"
    ).collect()
    return {str(r["file_name"]): r["line_count"] for r in rows}


def load(spark: Any, args: argparse.Namespace) -> tuple[int, dict[str, int]]:
    from pyspark.sql import functions as F

    cat = args.catalog
    silver_t = silver.Target(name=f"{cat}.silver.trade")
    quarantine_t = silver.Target(name=f"{cat}.quarantine.binance__trade")
    bronze_rows = spark.read.table(f"{cat}.bronze.binance__trades").where(
        F.col("_run_id") == args.run_id
    )
    if args.symbols:
        bronze_rows = bronze_rows.where(F.col("symbol").isin(args.symbols.split(",")))
    bronze_rows = bronze_rows.cache()
    n_bronze = int(bronze_rows.count())
    if n_bronze == 0:
        print(f"no bronze rows for run {args.run_id}")
        return silver.ReturnCode.NO_NEW_DATA, {}

    classified = silver.classify(silver.with_raw_line(bronze_rows)).cache()
    failures = silver.failed(classified)
    n_quarantined = silver.append_quarantine(
        spark, silver.to_quarantine(failures, args.run_id), quarantine_t
    )
    drift_files = int(classified.where(F.col("drift")).select("_source_ref").distinct().count())

    kept, dups = silver.dedup(silver.passed(classified))
    kept, dups = kept.cache(), dups.cache()
    n_inserted = silver.merge_into_silver(spark, silver.to_silver(kept, args.run_id), silver_t)

    dates = [r[0] for r in kept.select("trade_date").distinct().collect()]
    touched = silver_t.read(spark).where(F.col("trade_date").isin(dates))
    results = silver.reconcile_files(
        line_counts=line_counts(spark, cat, args.run_id),
        bronze_rows=bronze_rows,
        classified=classified,
        kept=kept,
        duplicates=dups,
        silver=touched,
    )
    silver.reconciliation_frame(spark, args.run_id, results).write.mode("append").saveAsTable(
        f"{cat}.ctl.p3_reconciliation"
    )

    gaps = silver.gap_counts(touched)
    stats = silver.symbol_stats(touched, gaps)
    observations = silver.build_observations(
        args.run_id, stats, volume_history(spark, cat, args.run_id), datetime.now(UTC)
    )
    silver.observations_frame(spark, observations).write.mode("append").saveAsTable(
        f"{cat}.ctl.p3_observation"
    )

    code = silver.run_return_code(
        drift_files=drift_files,
        reconciliation=results,
        quarantined=n_quarantined,
        bronze_rows=n_bronze,
    )
    for r in results:
        if not r.matches:
            print(f"RECONCILIATION FAILED {r}")
    for o in observations:
        if o.breached:
            print(
                f"WARNING {o.metric} {o.symbol}={o.value} band=({o.expected_low},{o.expected_high})"
            )
    totals = {
        "files": len(results),
        "bronze": n_bronze,
        "silver": n_inserted,
        "quarantined": n_quarantined,
    }
    print(f"run={args.run_id} code={int(code)} drift_files={drift_files} {totals}")
    return code, totals


def main(argv: list[str]) -> int:
    args = parse_args(argv)
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    run_sql_file(spark, "silver_trade.sql", args.catalog)
    if other_run_active(spark, args.catalog, args.run_id):
        print("another P3 run is active; exiting with code 2")
        return int(silver.ReturnCode.NO_NEW_DATA)  # non-zero: stops gold_market and optimize
    start_run(spark, args.catalog, args)
    try:
        if args.mode == "reprocess":
            rules = [r for r in args.rules.split(",") if r] or None
            result = silver.reprocess(
                spark,
                silver.Target(name=f"{args.catalog}.quarantine.binance__trade"),
                silver.Target(name=f"{args.catalog}.silver.trade"),
                args.run_id,
                rule_ids=rules,
            )
            print(f"reprocess {result}")
            code = silver.ReturnCode.SUCCESS
            totals = {"silver": result.resolved}
        else:
            code, totals = load(spark, args)
    except Exception:
        finish_run(spark, args.catalog, args.run_id, silver.ReturnCode.FAILURE, {})
        raise
    finish_run(spark, args.catalog, args.run_id, int(code), totals)
    # Codes 0-2 from the load let gold run (2: no bronze rows, gold finds no touched dates);
    # 3 (reconciliation) and 4 (drift) fail the task and stop gold.
    return 0 if code <= silver.ReturnCode.NO_NEW_DATA else int(code)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
