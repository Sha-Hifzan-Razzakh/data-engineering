"""E1-PR-22 tests on local Spark: casting, rules, dedup, MERGE, reprocessing, reconciliation.

Bronze rows come from the real bronze functions (:func:`e1.p3.bronze.read_batch` and
:func:`e1.p3.bronze.add_bronze_columns`) over fixture CSVs. Tests that write Delta tables
need the Delta jars (see ``conftest.py``) and skip without them.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import DataFrame, SparkSession

from e1.p3 import bronze, silver
from e1.p3.silver import ReturnCode, Rule

pytestmark = pytest.mark.spark

MS_2024 = "1,42000.10,0.0010,42.0001,1704067200123,True,True"  # 2024-01-01 00:00:00.123
US_2025 = "7,93000.00,0.0020,186.0000,1735689600123456,False,True"  # 2025-01-01 00:00:00.123456


@pytest.fixture(scope="module")
def spark() -> Iterator[SparkSession]:
    session = (
        SparkSession.builder.master("local[1]")
        .appName("e1-pr-22-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    # Silver reads bronze as stored, where _rescued_data was filled at load. Reading the
    # fixture CSVs directly, column pruning would skip the extra-field check, so turn it off.
    session.conf.set("spark.sql.csv.parser.columnPruning.enabled", "false")
    yield session
    session.stop()


@pytest.fixture
def delta(spark: SparkSession) -> SparkSession:
    if "DeltaSparkSessionExtension" not in spark.conf.get("spark.sql.extensions", ""):
        pytest.skip("Delta jars not on the classpath (set E1_SPARK_DELTA=1 with network)")
    return spark


def _csv(root: Path, symbol: str, period: str, lines: list[str]) -> Path:
    folder = root / symbol / period
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{symbol}-trades-{period}.csv"
    path.write_text("\n".join(lines) + "\n")
    return path


def _bronze(spark: SparkSession, root: Path, run_id: int = 11) -> DataFrame:
    return bronze.add_bronze_columns(bronze.read_batch(spark, str(root)), run_id)


def _classified(spark: SparkSession, root: Path) -> DataFrame:
    return silver.classify(silver.with_raw_line(_bronze(spark, root)))


def _rows(df: DataFrame, *cols: str) -> list[tuple[object, ...]]:
    return [tuple(r[c] for c in cols) for r in df.orderBy("symbol", "trade_id").collect()]


def test_ms_2024_and_us_2025_files_give_the_same_clock_time(
    spark: SparkSession, tmp_path: Path
) -> None:
    _csv(tmp_path, "BTCUSDT", "2024-01", [MS_2024])
    _csv(tmp_path, "BTCUSDT", "2025-01-01", [US_2025])
    df = silver.passed(_classified(spark, tmp_path))
    rows = {r["trade_id"]: r for r in df.collect()}
    assert rows[1]["trade_time_us"] == 1_704_067_200_123_000
    assert rows[7]["trade_time_us"] == 1_735_689_600_123_456
    ts1 = rows[1]["trade_ts"].replace(tzinfo=UTC)
    ts7 = rows[7]["trade_ts"].replace(tzinfo=UTC)
    assert ts1 == datetime(2024, 1, 1, 0, 0, 0, 123_000, UTC)
    assert ts7 == datetime(2025, 1, 1, 0, 0, 0, 123_456, UTC)
    assert ts1.time().replace(microsecond=0) == ts7.time().replace(microsecond=0)
    assert str(rows[1]["trade_date"]) == "2024-01-01" and str(rows[7]["trade_date"]) == "2025-01-01"


def test_silver_types_and_mapping(spark: SparkSession, tmp_path: Path) -> None:
    _csv(tmp_path, "BTCUSDT", "2024-01", [MS_2024])
    row = silver.to_silver(silver.passed(_classified(spark, tmp_path)), 11).collect()[0]
    assert row["price"] == Decimal("42000.10000000")
    assert row["qty"] == Decimal("0.00100000")
    assert row["is_buyer_maker"] is True and row["side"] == "sell"
    assert row["_run_id"] == 11
    assert tuple(silver.to_silver(silver.passed(_classified(spark, tmp_path)), 11).columns) == (
        silver.SILVER_COLUMNS
    )


def test_rules_quarantine_bad_lines_and_load_the_rest(spark: SparkSession, tmp_path: Path) -> None:
    _csv(
        tmp_path,
        "BTCUSDT",
        "2024-01",
        [
            MS_2024,
            "2,0,0.0010,0,1704067200124,True,True",  # S01: price zero
            # S03: 2024-02-01 in a January file
            "3,42000.10,0.0010,42.0001,1706745600000,True,True",
            "X4,42000.10,0.0010,42.0001,1704067200125,True,True",  # B02: malformed trade id
            "5,42000.10,0.0010,42.0001,1704067200126,maybe,True",  # B02: bad boolean
        ],
    )
    classified = _classified(spark, tmp_path)
    assert _rows(silver.passed(classified), "trade_id") == [(1,)]
    failures = {r["raw_line"]: r["rule_id"] for r in silver.failed(classified).collect()}
    assert failures["2,0,0.0010,0,1704067200124,True,True"] == Rule.S01
    assert failures["3,42000.10,0.0010,42.0001,1706745600000,True,True"] == Rule.S03
    assert failures["X4,42000.10,0.0010,42.0001,1704067200125,True,True"] == Rule.B02
    assert failures["5,42000.10,0.0010,42.0001,1704067200126,maybe,True"] == Rule.B02
    q = silver.to_quarantine(silver.failed(classified), 11).collect()
    assert {r["status"] for r in q} == {"open"}
    assert all(len(r["quarantine_id"]) == 64 and r["reason"] for r in q)
    assert tuple(silver.to_quarantine(silver.failed(classified), 11).columns) == (
        silver.QUARANTINE_COLUMNS
    )


def test_extra_column_fails_the_whole_file(spark: SparkSession, tmp_path: Path) -> None:
    _csv(tmp_path, "BTCUSDT", "2024-01", [MS_2024, MS_2024.replace("1,", "2,", 1) + ",NEW"])
    _csv(tmp_path, "ETHUSDT", "2024-01", [MS_2024])
    classified = _classified(spark, tmp_path)
    assert _rows(silver.passed(classified), "symbol", "trade_id") == [("ETHUSDT", 1)]
    btc = classified.where("symbol = 'BTCUSDT'").collect()
    assert {r["rule_id"] for r in btc} == {Rule.DRIFT} and all(r["drift"] for r in btc)


def test_duplicate_trade_ids_collapse(spark: SparkSession, tmp_path: Path) -> None:
    _csv(
        tmp_path, "BTCUSDT", "2024-01", [MS_2024, MS_2024, MS_2024.replace("42000.10", "42000.20")]
    )
    kept, dropped = silver.dedup(silver.passed(_classified(spark, tmp_path)))
    assert kept.count() == 1 and dropped.count() == 2


def test_gap_count_reported(spark: SparkSession, tmp_path: Path) -> None:
    lines = [MS_2024, MS_2024.replace("1,", "2,", 1), MS_2024.replace("1,", "5,", 1)]
    _csv(tmp_path, "BTCUSDT", "2024-01", lines)
    gaps = silver.gap_counts(silver.passed(_classified(spark, tmp_path))).collect()
    assert [(r["symbol"], r["trade_id_gaps"]) for r in gaps] == [("BTCUSDT", 2)]


def test_line_counts_reconcile(spark: SparkSession, tmp_path: Path) -> None:
    _csv(tmp_path, "BTCUSDT", "2024-01", [MS_2024, MS_2024, "2,0,1,0,1704067200124,True,True"])
    b = _bronze(spark, tmp_path)
    classified = silver.classify(silver.with_raw_line(b))
    kept, dups = silver.dedup(silver.passed(classified))
    name = "BTCUSDT-trades-2024-01"
    good = silver.reconcile_files(
        line_counts={f"{name}.zip": 3},
        bronze_rows=b,
        classified=classified,
        kept=kept,
        duplicates=dups,
        silver=kept,
    )
    assert [(r.bronze_rows, r.silver_rows, r.quarantined_rows, r.duplicate_rows) for r in good] == [
        (3, 1, 1, 1)
    ]
    assert good[0].matches
    # One line deleted from bronze: the ingest log still says 3, so the run fails with code 3.
    short = silver.reconcile_files(
        line_counts={f"{name}.zip": 4},
        bronze_rows=b,
        classified=classified,
        kept=kept,
        duplicates=dups,
        silver=kept,
    )
    assert not short[0].matches
    code = silver.run_return_code(drift_files=0, reconciliation=short, quarantined=1, bronze_rows=3)
    assert code is ReturnCode.QUALITY_THRESHOLD
    # A passed row that never reached silver is silent loss.
    lost = silver.reconcile_files(
        line_counts={f"{name}.zip": 3},
        bronze_rows=b,
        classified=classified,
        kept=kept,
        duplicates=dups,
        silver=kept.limit(0),
    )
    assert lost[0].missing_in_silver == 1 and not lost[0].matches


def test_merge_twice_changes_nothing(delta: SparkSession, tmp_path: Path) -> None:
    _csv(tmp_path / "csv", "BTCUSDT", "2024-01", [MS_2024, MS_2024.replace("1,", "2,", 1)])
    target = silver.Target(path=str(tmp_path / "silver_trade"))
    kept, _ = silver.dedup(silver.passed(_classified(delta, tmp_path / "csv")))
    rows = silver.to_silver(kept, 11)
    assert silver.merge_into_silver(delta, rows, target) == 2
    assert silver.merge_into_silver(delta, silver.to_silver(kept, 12), target) == 0
    table = target.read(delta)
    assert table.count() == 2
    assert {r["_run_id"] for r in table.select("_run_id").collect()} == {11}  # first write wins
    assert delta.sql(f"DESCRIBE DETAIL delta.`{target.path}`").collect()[0]["partitionColumns"] == [
        "trade_date"
    ]


def test_reprocess_resolves_a_fixed_row(delta: SparkSession, tmp_path: Path) -> None:
    bad = "9,42000.10,0.0010,42.0001,1704067200999,yes,True"  # B02 until the parser maps 'yes'
    _csv(tmp_path / "csv", "BTCUSDT", "2024-01", [MS_2024, bad])
    classified = _classified(delta, tmp_path / "csv")
    quarantine = silver.Target(path=str(tmp_path / "quarantine"))
    target = silver.Target(path=str(tmp_path / "silver_trade"))
    assert (
        silver.append_quarantine(
            delta, silver.to_quarantine(silver.failed(classified), 11), quarantine
        )
        == 1
    )
    assert (
        silver.append_quarantine(
            delta, silver.to_quarantine(silver.failed(classified), 11), quarantine
        )
        == 0
    )
    kept, _ = silver.dedup(silver.passed(classified))
    silver.merge_into_silver(delta, silver.to_silver(kept, 11), target)

    # Without a fix the row stays open.
    unchanged = silver.reprocess(delta, quarantine, target, run_id=12)
    assert (unchanged.examined, unchanged.resolved, unchanged.still_open) == (1, 0, 1)

    def fixed_parser(open_rows: DataFrame) -> DataFrame:
        from pyspark.sql import functions as F

        return silver.bronze_from_quarantine(
            open_rows.withColumn("raw_line", F.regexp_replace("raw_line", ",yes,", ",True,"))
        )

    result = silver.reprocess(delta, quarantine, target, run_id=13, parser=fixed_parser)
    assert (result.examined, result.resolved, result.still_open) == (1, 1, 0)
    q = quarantine.read(delta).collect()[0]
    assert (q["status"], q["resolved_run_id"]) == ("resolved", 13)
    assert sorted(r["trade_id"] for r in target.read(delta).collect()) == [1, 9]
