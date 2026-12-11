"""E1-PR-24 plan parsing and benchmark rules (no Spark)."""

from __future__ import annotations

from datetime import date

import pytest

from e1.p3 import perf

FORMATTED = """
== Physical Plan ==
* ColumnarToRow (2)
+- Scan parquet  (1)

(1) Scan parquet
Output [3]: [symbol#12, trade_id#13L, trade_date#18]
Batched: true
Location: PreparedDeltaFileIndex [file:/tmp/t]
PartitionFilters: [isnotnull(trade_date#18), (trade_date#18 = 2024-01-02)]
PushedFilters: [IsNotNull(symbol), EqualTo(symbol,BTCUSDT)]
ReadSchema: struct<symbol:string,trade_id:bigint>
"""

SIMPLE = (
    "FileScan parquet [symbol#1,trade_date#5] Batched: true, DataFilters: [], Format: Parquet, "
    "Location: TahoeLogFileIndex[file:/tmp/t], PartitionFilters: [trade_date#5 IN (2024-01-01,"
    "2024-01-02)], PushedFilters: [], ReadSchema: struct<symbol:string>"
)

NO_FILTER = """
(1) Scan parquet
PartitionFilters: [isnotnull(trade_date#18)]
"""


def test_partition_filters_from_formatted_plan() -> None:
    assert perf.partition_filters(FORMATTED) == [
        "isnotnull(trade_date)",
        "(trade_date = 2024-01-02)",
    ]
    assert perf.has_partition_filter(FORMATTED)


def test_partition_filters_from_simple_plan_with_nested_brackets() -> None:
    assert perf.partition_filters(SIMPLE) == ["trade_date IN (2024-01-01,2024-01-02)"]
    assert perf.has_partition_filter(SIMPLE)


def test_isnotnull_alone_is_not_pruning() -> None:
    assert not perf.has_partition_filter(NO_FILTER)
    assert not perf.has_partition_filter("no scans here")
    assert perf.partition_filters("PartitionFilters: []") == []


def test_partition_values_from_paths() -> None:
    paths = [
        "file:/tmp/t/trade_date=2024-01-02/part-0001.parquet",
        "s3://b/t/trade_date=2024-01-02/part-0002.parquet",
        "file:/tmp/t/symbol=BTCUSDT/trade_date=2024-01-03/part-0001.parquet",
        "file:/tmp/t/part-unpartitioned.parquet",
    ]
    assert perf.partition_values(paths) == {"2024-01-02", "2024-01-03"}
    assert perf.partition_values(paths, column="symbol") == {"BTCUSDT"}


def test_benchmark_target() -> None:
    assert perf.meets_target(599.9) and perf.meets_target(600)
    assert not perf.meets_target(601)
    with pytest.raises(ValueError):
        perf.meets_target(-1)
    result = perf.BenchmarkResult(
        run_id=1, symbol="BTCUSDT", trade_date=date(2024, 1, 2), trade_count=10, seconds=700
    )
    assert not result.met
    assert result.as_row()[6] is False
