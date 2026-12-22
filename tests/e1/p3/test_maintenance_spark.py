"""E1-PR-24 storage maintenance on local Spark with Delta.

OPTIMIZE compaction, partition pruning, time-travel restore, the VACUUM guard, idempotent
table properties and the busiest-day benchmark. These need the Delta jars (see
``conftest.py``) and skip without them; the spark CI workflow runs them.
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DecimalType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from e1.p3 import maintenance, perf
from e1.p3.silver import Target

pytestmark = pytest.mark.spark

D1, D2, D3 = date(2024, 1, 1), date(2024, 1, 2), date(2024, 1, 3)

TRADE_SCHEMA = StructType(
    [
        StructField("symbol", StringType(), False),
        StructField("trade_id", LongType(), False),
        StructField("price", DecimalType(20, 8), False),
        StructField("trade_date", DateType(), False),
    ]
)


@pytest.fixture(scope="module")
def spark() -> Iterator[SparkSession]:
    session = (
        SparkSession.builder.master("local[2]")
        .appName("e1-pr-24-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def delta(spark: SparkSession) -> SparkSession:
    if "DeltaSparkSessionExtension" not in spark.conf.get("spark.sql.extensions", ""):
        pytest.skip("Delta jars not on the classpath (set E1_SPARK_DELTA=1 with network)")
    return spark


def trades(spark: SparkSession, rows: list[tuple[str, int, str, date]]) -> DataFrame:
    return spark.createDataFrame([(s, i, Decimal(p), d) for s, i, p, d in rows], TRADE_SCHEMA)


def append(spark: SparkSession, path: Path, rows: list[tuple[str, int, str, date]]) -> None:
    """One small commit; coalesce(1) writes one file per partition it touches."""
    (
        trades(spark, rows)
        .coalesce(1)
        .write.format("delta")
        .mode("append")
        .partitionBy("trade_date")
        .save(str(path))
    )


def parquet_files(path: Path) -> int:
    return sum(
        1
        for root, _, files in os.walk(path)
        if "_delta_log" not in root
        for f in files
        if f.endswith(".parquet")
    )


def small_appends(spark: SparkSession, path: Path, batches: int = 5) -> None:
    for b in range(batches):
        append(
            spark,
            path,
            [
                ("BTCUSDT", b * 10 + 1, "100.0", D1),
                ("ETHUSDT", b * 10 + 2, "10.0", D1),
                ("BTCUSDT", b * 10 + 3, "101.0", D2),
                ("ETHUSDT", b * 10 + 4, "11.0", D2),
            ],
        )


def test_optimize_reduces_file_count_and_records_before_after(
    delta: SparkSession, tmp_path: Path
) -> None:
    table = Target(path=str(tmp_path / "trade"))
    small_appends(delta, tmp_path / "trade", batches=5)
    assert maintenance.file_stats(delta, table).num_files == 10  # 5 commits x 2 partitions

    only_d2 = maintenance.optimize(delta, table, run_id=1, since=D2)
    assert (only_d2.files_before, only_d2.files_after) == (10, 6)  # D1 left alone
    assert only_d2.partition_filter == "trade_date >= '2024-01-02'"

    rec = maintenance.optimize(delta, table, run_id=1, since=D1)
    assert rec.files_before == 6 and rec.files_after == 2  # one file per partition
    assert rec.status == "succeeded" and rec.detail and "avg_file_mb=" in rec.detail
    assert Target(path=str(tmp_path / "trade")).read(delta).count() == 20  # no rows lost

    log = Target(path=str(tmp_path / "ctl_p3_maintenance"))
    assert maintenance.record(delta, [only_d2, rec], log) == 2
    rows = log.read(delta).orderBy("files_before", ascending=False).collect()
    assert [(r["files_before"], r["files_after"]) for r in rows] == [(10, 6), (6, 2)]
    assert {r["operation"] for r in rows} == {"OPTIMIZE"}


def test_one_symbol_one_day_reads_one_partition(delta: SparkSession, tmp_path: Path) -> None:
    path = tmp_path / "trade"
    for d in (D1, D2, D3):
        append(delta, path, [("BTCUSDT", 1, "100.0", d), ("ETHUSDT", 2, "10.0", d)])
    table = Target(path=str(path))
    assert perf.partitions_read(table.read(delta)) == {"2024-01-01", "2024-01-02", "2024-01-03"}

    query = table.read(delta).where((F.col("trade_date") == D2) & (F.col("symbol") == "BTCUSDT"))
    plan = perf.explain_text(query)
    assert perf.has_partition_filter(plan), plan
    assert any("2024-01-02" in f for f in perf.partition_filters(plan))
    assert perf.partitions_read(query) == {"2024-01-02"}
    assert query.count() == 1


def test_restore_previous_version_brings_back_row_counts(
    delta: SparkSession, tmp_path: Path
) -> None:
    from delta.tables import DeltaTable

    path = tmp_path / "trade"
    small_appends(delta, path, batches=2)
    table = Target(path=str(path))
    before = table.read(delta).count()
    DeltaTable.forPath(delta, str(path)).delete(F.col("trade_date") == D2)
    assert table.read(delta).count() == before // 2

    dry, hist = maintenance.restore(delta, table, run_id=3, steps_back=1)
    assert dry.status == "dry_run" and "VERSION AS OF" in (dry.detail or "")
    assert hist[0].operation == "DELETE"
    assert table.read(delta).count() == before // 2  # the dry run changed nothing

    done, _ = maintenance.restore(delta, table, run_id=3, steps_back=1, execute=True)
    assert done.status == "succeeded"
    assert table.read(delta).count() == before
    assert maintenance.history(delta, table)[0].operation == "RESTORE"


def test_vacuum_refuses_below_168_hours_without_the_flag(
    delta: SparkSession, tmp_path: Path
) -> None:
    path = tmp_path / "trade"
    small_appends(delta, path, batches=2)
    trades(delta, [("BTCUSDT", 99, "1.0", D1)]).write.format("delta").mode("overwrite").partitionBy(
        "trade_date"
    ).save(str(path))
    table = Target(path=str(path))
    on_disk = parquet_files(path)
    assert on_disk > maintenance.file_stats(delta, table).num_files  # old files still there

    with pytest.raises(ValueError, match="below the 168h minimum"):
        maintenance.vacuum(delta, table, run_id=4, retention_hours=0)
    assert parquet_files(path) == on_disk  # nothing deleted

    rec = maintenance.vacuum(delta, table, run_id=4, retention_hours=0, allow_below_minimum=True)
    assert rec.retention_hours == 0
    assert parquet_files(path) == maintenance.file_stats(delta, table).num_files
    assert delta.conf.get(maintenance.RETENTION_CHECK_CONF, "true") == "true"  # restored


def test_table_properties_are_applied_idempotently(delta: SparkSession, tmp_path: Path) -> None:
    path = tmp_path / "trade"
    append(delta, path, [("BTCUSDT", 1, "100.0", D1)])
    table = Target(path=str(path))

    first = maintenance.apply_properties(delta, table, run_id=5, databricks=False)
    assert first.status == "succeeded"
    assert first.detail == "delta.deletedFileRetentionDuration, delta.logRetentionDuration"
    props = maintenance.current_properties(delta, table)
    assert props["delta.deletedFileRetentionDuration"] == "interval 7 days"
    assert props["delta.logRetentionDuration"] == "interval 30 days"

    second = maintenance.apply_properties(delta, table, run_id=5, databricks=False)
    assert second.status == "skipped"


SILVER_SCHEMA = StructType(
    [
        StructField("symbol", StringType(), False),
        StructField("trade_id", LongType(), False),
        StructField("price", DecimalType(20, 8), False),
        StructField("qty", DecimalType(28, 8), False),
        StructField("quote_qty", DecimalType(28, 8), False),
        StructField("trade_time_us", LongType(), False),
        StructField("is_buyer_maker", BooleanType(), False),
        StructField("_run_id", LongType(), False),
    ]
)


def silver_rows(spark: SparkSession) -> DataFrame:
    def us(d: date, second: int) -> int:
        midnight = datetime(d.year, d.month, d.day, tzinfo=UTC)
        return int((midnight + timedelta(seconds=second)).timestamp() * 1_000_000)

    raw = [
        ("BTCUSDT", 1, "100", "1", us(D2, 1), False),
        ("BTCUSDT", 2, "101", "1", us(D2, 2), True),
        ("BTCUSDT", 3, "102", "1", us(D2, 70), False),
        ("ETHUSDT", 4, "10", "1", us(D1, 1), False),
    ]
    rows = [
        (s, i, Decimal(p), Decimal(q), Decimal(p) * Decimal(q), t, m, 1) for s, i, p, q, t, m in raw
    ]
    df = spark.createDataFrame(rows, SILVER_SCHEMA)
    ts = F.timestamp_micros(F.col("trade_time_us"))  # type: ignore[attr-defined]
    return (
        df.withColumn("trade_ts", ts)
        .withColumn("trade_date", F.to_date("trade_ts"))
        .withColumn("side", F.when(F.col("is_buyer_maker"), "sell").otherwise("buy"))
    )


def test_benchmark_times_the_busiest_symbol_day(delta: SparkSession, tmp_path: Path) -> None:
    silver = silver_rows(delta)
    assert perf.busiest_symbol_day(silver) == ("BTCUSDT", D2, 3)
    assert perf.busiest_symbol_day(silver, ["ETHUSDT"]) == ("ETHUSDT", D1, 1)

    ticks = iter([100.0, 102.5])
    result = perf.benchmark_busiest_day(delta, silver, run_id=6, clock=lambda: next(ticks))
    assert result is not None
    assert (result.symbol, result.trade_date, result.trade_count) == ("BTCUSDT", D2, 3)
    assert result.seconds == pytest.approx(2.5) and result.met

    target = Target(path=str(tmp_path / "ctl_p3_benchmark"))
    perf.record_benchmark(delta, result, target)
    row = target.read(delta).collect()[0]
    assert (row["symbol"], row["trade_count"], row["met"]) == ("BTCUSDT", 3, True)
