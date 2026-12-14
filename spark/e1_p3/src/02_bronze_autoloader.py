# Databricks task: bronze_autoloader (E1-PR-21).
# Unzips verified Binance ZIPs, loads new CSVs into bronze.binance__trades with Auto Loader
# (availableNow), marks the files 'loaded' in bronze.binance__ingest_log, archives them, and
# warns when any row carries _rescued_data (schema drift).
from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Any

from e1.p3 import bronze
from e1.p3.landing import FileStatus, Granularity, TradeFile

SQL_DIR = Path(__file__).resolve().parent.parent / "sql"


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Load verified Binance trades into bronze")
    parser.add_argument("--catalog", default="e1_bank")
    parser.add_argument("--run-id", type=int, required=True, help="Databricks job run id")
    return parser.parse_args(argv)


def run_sql_file(spark: Any, name: str, catalog: str) -> None:
    ddl = (SQL_DIR / name).read_text().replace("${catalog}", catalog)
    for statement in (s.strip() for s in ddl.split(";")):
        lines = [ln for ln in statement.splitlines() if not ln.strip().startswith("--")]
        if "\n".join(lines).strip():
            spark.sql("\n".join(lines))


def verified_zips(spark: Any, catalog: str, paths: bronze.BronzePaths) -> list[Path]:
    rows = spark.sql(
        f"SELECT symbol, granularity, period FROM {catalog}.bronze.binance__ingest_log "
        f"WHERE status = '{FileStatus.VERIFIED}'"
    ).collect()
    files = [TradeFile(r["symbol"], Granularity(r["granularity"]), r["period"]) for r in rows]
    return [Path(f.volume_path(paths.zip_root)) for f in files]


def mark_loaded(spark: Any, catalog: str, csv_paths: list[str], run_id: int) -> None:
    names = [Path(p).name.replace(".csv", ".zip") for p in csv_paths]
    if not names:
        return
    spark.createDataFrame([(n,) for n in names], "file_name STRING").createOrReplaceTempView(
        "loaded_files"
    )
    spark.sql(
        f"""
        MERGE INTO {catalog}.bronze.binance__ingest_log AS t
        USING loaded_files AS s ON t.file_name = s.file_name
        WHEN MATCHED THEN UPDATE SET t.status = '{FileStatus.LOADED}', t.loaded_run_id = {run_id}
        """
    )


def main(argv: list[str]) -> int:
    args = parse_args(argv)
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    paths = bronze.BronzePaths(args.catalog)
    run_sql_file(spark, "ingest_log.sql", args.catalog)
    run_sql_file(spark, "bronze_trades.sql", args.catalog)

    zips = [z for z in verified_zips(spark, args.catalog, paths) if z.exists()]
    csvs = bronze.extract_csvs(zips, Path(paths.csv_root))
    print(f"verified_zips={len(zips)} csv_ready={len(csvs)}")

    stream = bronze.add_bronze_columns(bronze.read_stream(spark, paths), args.run_id)
    bronze.write_stream(stream, paths).awaitTermination()

    refs = spark.sql(
        f"SELECT DISTINCT _source_ref FROM {paths.table} WHERE _run_id = {args.run_id}"
    ).collect()
    loaded = bronze.loaded_files(refs)
    mark_loaded(spark, args.catalog, loaded, args.run_id)
    zips_loaded = [bronze.zip_for_csv(p, paths.zip_root) for p in loaded]
    bronze.archive_files(loaded, paths.csv_root, f"{paths.archive_root}/csv")
    bronze.archive_files(zips_loaded, paths.zip_root, f"{paths.archive_root}/zip")

    rescued = spark.sql(
        f"SELECT count(*) AS n FROM {paths.table} "
        f"WHERE _run_id = {args.run_id} AND _rescued_data IS NOT NULL"
    ).collect()[0]["n"]
    if rescued:
        # Drift rule: extra or unparseable fields. Silver (PR-22) quarantines these rows and
        # records return code 1 in ctl.p3_run.
        print(f"WARNING schema drift: {rescued} rows with _rescued_data in run {args.run_id}")
    print(f"files_loaded={len(loaded)} rescued_rows={rescued}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
