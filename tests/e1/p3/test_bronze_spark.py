"""E1-PR-21 tests on local Spark: schema, header handling, rescued data, rerun safety.

Auto Loader itself runs only on Databricks; there its checkpoint gives "a file loads once".
Here :func:`e1.p3.bronze.load_batch` gives the same guarantee by ``_source_ref``, and the
row-shaping functions are the same ones the stream uses.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession

from e1.p3 import bronze

pytestmark = pytest.mark.spark

HEADER = "id,price,qty,quote_qty,time,is_buyer_maker,is_best_match"
ROW_1 = "1,42000.10,0.0010,42.0001,1704067200123,True,True"
ROW_2 = "2,42000.20,0.0020,84.0004,1704067200124,False,True"
ROW_US = "3,93000.00,0.0020,186.0000,1735689600123456,False,True"


@pytest.fixture(scope="module")
def spark() -> Iterator[SparkSession]:
    session = (
        SparkSession.builder.master("local[1]")
        .appName("e1-pr-21-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def _csv(root: Path, symbol: str, period: str, lines: list[str]) -> Path:
    folder = root / symbol / period
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{symbol}-trades-{period}.csv"
    path.write_text("\n".join(lines) + "\n")
    return path


def _bronze(spark: SparkSession, root: Path, run_id: int = 7) -> list[dict[str, object]]:
    df = bronze.add_bronze_columns(bronze.read_batch(spark, str(root)), run_id)
    return [r.asDict() for r in df.orderBy("symbol", "trade_id").collect()]


def test_schema_parses_files_with_and_without_header(spark: SparkSession, tmp_path: Path) -> None:
    _csv(tmp_path, "BTCUSDT", "2024-01", [ROW_1, ROW_2])
    _csv(tmp_path, "ETHUSDT", "2024-01", [HEADER, ROW_1])
    rows = _bronze(spark, tmp_path)
    assert [(r["symbol"], r["trade_id"]) for r in rows] == [
        ("BTCUSDT", 1),
        ("BTCUSDT", 2),
        ("ETHUSDT", 1),
    ]
    assert all(r["_rescued_data"] is None for r in rows)
    assert rows[0]["price"] == "42000.10"  # text, trailing zero kept
    assert rows[0]["time"] == 1704067200123


def test_columns_and_types(spark: SparkSession, tmp_path: Path) -> None:
    _csv(tmp_path, "BTCUSDT", "2025-01-02", [ROW_US])
    df = bronze.add_bronze_columns(bronze.read_batch(spark, str(tmp_path)), 7)
    assert tuple(df.columns) == bronze.BRONZE_COLUMNS
    types = dict(df.dtypes)
    assert types["price"] == types["qty"] == "string"
    assert types["trade_id"] == types["time"] == types["_run_id"] == "bigint"
    assert types["_ingest_date"] == "date"
    row = df.collect()[0]
    assert row["time"] == 1735689600123456  # microseconds survive as BIGINT


def test_symbol_and_period_from_path(spark: SparkSession, tmp_path: Path) -> None:
    _csv(tmp_path, "SOLUSDT", "2026-12-10", [ROW_1])
    row = _bronze(spark, tmp_path, run_id=42)[0]
    assert (row["symbol"], row["period"], row["_run_id"]) == ("SOLUSDT", "2026-12-10", 42)
    assert str(row["_source_ref"]).endswith("SOLUSDT/2026-12-10/SOLUSDT-trades-2026-12-10.csv")
    assert row["_ingested_at"] is not None and row["_source_line"] is None


def test_extra_column_lands_in_rescued_data(spark: SparkSession, tmp_path: Path) -> None:
    _csv(tmp_path, "BTCUSDT", "2024-01", [ROW_1, ROW_2 + ",NEWFIELD"])
    rows = _bronze(spark, tmp_path)
    assert rows[0]["_rescued_data"] is None
    assert json.loads(str(rows[1]["_rescued_data"])) == {"_c7": "NEWFIELD"}
    assert rows[1]["trade_id"] == 2  # the seven known fields still load


def test_unparseable_value_is_rescued_not_dropped(spark: SparkSession, tmp_path: Path) -> None:
    _csv(tmp_path, "BTCUSDT", "2024-01", ["X1,42000.10,0.0010,42.0001,1704067200123,True,True"])
    rows = _bronze(spark, tmp_path)
    assert len(rows) == 1 and rows[0]["trade_id"] is None
    assert "_corrupt_record" in json.loads(str(rows[0]["_rescued_data"]))


def test_loading_same_files_twice_adds_no_rows(spark: SparkSession, tmp_path: Path) -> None:
    source, target = tmp_path / "csv", str(tmp_path / "bronze_table")
    _csv(source, "BTCUSDT", "2024-01", [ROW_1, ROW_2])
    assert bronze.load_batch(spark, str(source), target, run_id=1, fmt="parquet") == 2
    assert bronze.load_batch(spark, str(source), target, run_id=2, fmt="parquet") == 0
    _csv(source, "BTCUSDT", "2024-02", [ROW_1])
    assert bronze.load_batch(spark, str(source), target, run_id=3, fmt="parquet") == 1
    table = spark.read.parquet(target)
    assert table.count() == 3
    assert sorted(r["_run_id"] for r in table.select("_run_id").distinct().collect()) == [1, 3]
