"""Partition-pruning checks and the busiest-day benchmark for P3 (E1-PR-24).

Two P3 requirements are measured here:

* **One symbol for one day scans one date partition.** :func:`explain_text` captures the
  formatted physical plan, :func:`partition_filters` pulls the ``PartitionFilters`` of every
  file scan out of it, and :func:`files_read` / :func:`partitions_read` list the files and
  ``trade_date`` partitions a query actually reads.
* **The busiest BTCUSDT day finishes with no task over 10 minutes.** :func:`benchmark_busiest_day`
  finds the symbol-day with the most trades in silver, times the two gold builds for it
  (minute bars and daily roll-up, forced with ``count()``, nothing written) and returns a
  :class:`BenchmarkResult`; :func:`record_benchmark` appends it to ``ctl.p3_benchmark``.
  Task duration needs the Spark UI or system tables; the wall-clock time of the build is
  the job-level proxy recorded here.

Plan parsing and the target check are plain functions, tested in the main CI.
"""

from __future__ import annotations

import contextlib
import io
import re
import time
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

    from e1.p3.silver import Target

BENCHMARK_TARGET_SECONDS = 600  # P3 requirement: no task over 10 minutes
PARTITION_COLUMN = "trade_date"
_EXPR_ID = re.compile(r"#\d+L?")
_PARTITION_VALUE = re.compile(r"(?:^|/)trade_date=(\d{4}-\d{2}-\d{2})(?:/|$)")


# ---------------------------------------------------------------------------------------
# Plan parsing (no Spark)
# ---------------------------------------------------------------------------------------


def _bracketed_after(text: str, marker: str) -> list[str]:
    """Contents of every ``marker[ ... ]`` in ``text``, honouring nested brackets."""
    found: list[str] = []
    start = 0
    while (i := text.find(marker, start)) != -1:
        j = i + len(marker)
        while j < len(text) and text[j] == " ":
            j += 1
        if j >= len(text) or text[j] != "[":
            start = j
            continue
        depth, k = 0, j
        while k < len(text):
            if text[k] == "[":
                depth += 1
            elif text[k] == "]":
                depth -= 1
                if depth == 0:
                    break
            k += 1
        found.append(text[j + 1 : k])
        start = k + 1
    return found


def _split_top_level(body: str) -> list[str]:
    parts: list[str] = []
    current: list[str] = []
    depth = 0
    for ch in body:
        if ch in "([":
            depth += 1
        elif ch in ")]":
            depth -= 1
        if ch == "," and depth == 0:
            parts.append("".join(current).strip())
            current = []
        else:
            current.append(ch)
    tail = "".join(current).strip()
    if tail:
        parts.append(tail)
    return parts


def partition_filters(plan: str) -> list[str]:
    """Every ``PartitionFilters`` expression in a plan, expression ids removed."""
    filters: list[str] = []
    for body in _bracketed_after(plan, "PartitionFilters:"):
        filters.extend(_EXPR_ID.sub("", f) for f in _split_top_level(body) if f)
    return filters


def has_partition_filter(plan: str, column: str = PARTITION_COLUMN) -> bool:
    """True when a scan filters ``column`` by value, not just ``isnotnull(column)``."""
    for f in partition_filters(plan):
        if column in f and not re.fullmatch(rf"isnotnull\({column}\)", f.strip()):
            return True
    return False


def partition_values(paths: Iterable[str], column: str = PARTITION_COLUMN) -> set[str]:
    """``trade_date`` values in Hive-style file paths (``.../trade_date=2024-01-02/...``)."""
    pattern = (
        _PARTITION_VALUE
        if column == PARTITION_COLUMN
        else re.compile(rf"(?:^|/){re.escape(column)}=([^/]+)(?:/|$)")
    )
    values: set[str] = set()
    for p in paths:
        m = pattern.search(p)
        if m:
            values.add(m.group(1))
    return values


@dataclass
class BenchmarkResult:
    """One row of ``ctl.p3_benchmark``."""

    run_id: int
    symbol: str
    trade_date: date
    trade_count: int
    seconds: float
    target_seconds: int = BENCHMARK_TARGET_SECONDS
    salt_buckets: int = 0
    measured_at: datetime = field(default_factory=lambda: datetime.now(UTC))

    @property
    def met(self) -> bool:
        return meets_target(self.seconds, self.target_seconds)

    def as_row(self) -> tuple[Any, ...]:
        return (
            self.run_id,
            self.symbol,
            self.trade_date,
            self.trade_count,
            float(self.seconds),
            self.target_seconds,
            self.met,
            self.salt_buckets,
            self.measured_at,
        )


def meets_target(seconds: float, target_seconds: int = BENCHMARK_TARGET_SECONDS) -> bool:
    if seconds < 0:
        raise ValueError("seconds must be zero or more")
    return seconds <= target_seconds


# ---------------------------------------------------------------------------------------
# Spark helpers
# ---------------------------------------------------------------------------------------


def explain_text(df: DataFrame, mode: str = "formatted") -> str:
    """The physical plan as text (what ``df.explain(mode)`` would print)."""
    try:
        frame: Any = df  # private PySpark handles: the same call df.explain() makes
        jvm = frame.sparkSession._jvm
        return str(jvm.PythonSQLUtils.explainString(frame._jdf.queryExecution(), mode))
    except Exception:  # fall back to capturing explain()'s print
        buffer = io.StringIO()
        with contextlib.redirect_stdout(buffer):
            df.explain(mode=mode)
        return buffer.getvalue()


def files_read(df: DataFrame) -> set[str]:
    """Distinct data files a query reads, through ``input_file_name()``."""
    from pyspark.sql import functions as F

    rows = df.select(F.input_file_name().alias("f")).distinct().collect()
    return {str(r["f"]) for r in rows if r["f"]}


def partitions_read(df: DataFrame, column: str = PARTITION_COLUMN) -> set[str]:
    return partition_values(files_read(df), column)


def busiest_symbol_day(
    silver: DataFrame, symbols: Sequence[str] = ()
) -> tuple[str, date, int] | None:
    """The symbol and ``trade_date`` with the most silver trades, and that count."""
    from pyspark.sql import functions as F

    rows = silver
    if symbols:
        rows = rows.where(F.col("symbol").isin(list(symbols)))
    top = (
        rows.groupBy("symbol", PARTITION_COLUMN)
        .count()
        .orderBy(F.col("count").desc(), "symbol", PARTITION_COLUMN)
        .limit(1)
        .collect()
    )
    if not top:
        return None
    return str(top[0]["symbol"]), top[0][PARTITION_COLUMN], int(top[0]["count"])


def benchmark_busiest_day(
    spark: SparkSession,
    silver: DataFrame,
    *,
    run_id: int,
    symbols: Sequence[str] = (),
    fx: DataFrame | None = None,
    salt_buckets: int = 0,
    target_seconds: int = BENCHMARK_TARGET_SECONDS,
    clock: Callable[[], float] = time.perf_counter,
) -> BenchmarkResult | None:
    """Time the gold builds for the busiest symbol-day; nothing is written."""
    from e1.p3 import gold

    pick = busiest_symbol_day(silver, symbols)
    if pick is None:
        return None
    symbol, day, count = pick
    started = clock()
    trades = gold.trades_for(silver, [day], [symbol]).cache()
    try:
        rates, _ = gold.usd_rates(spark, [day], fx)
        minutes = gold.ohlcv_minute(trades, rates)
        minutes.count()
        gold.symbol_daily(minutes, trades, rates, salt_buckets=salt_buckets).count()
    finally:
        trades.unpersist()
    return BenchmarkResult(
        run_id=run_id,
        symbol=symbol,
        trade_date=day,
        trade_count=count,
        seconds=clock() - started,
        target_seconds=target_seconds,
        salt_buckets=salt_buckets,
    )


def record_benchmark(spark: SparkSession, result: BenchmarkResult, target: Target) -> None:
    """Append one benchmark row to ``ctl.p3_benchmark`` (or a Delta path in tests)."""
    from pyspark.sql.types import (
        BooleanType,
        DateType,
        DoubleType,
        IntegerType,
        LongType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    schema = StructType(
        [
            StructField("run_id", LongType(), False),
            StructField("symbol", StringType(), False),
            StructField("trade_date", DateType(), False),
            StructField("trade_count", LongType(), False),
            StructField("seconds", DoubleType(), False),
            StructField("target_seconds", IntegerType(), False),
            StructField("met", BooleanType(), False),
            StructField("salt_buckets", IntegerType(), False),
            StructField("measured_at", TimestampType(), False),
        ]
    )
    df = spark.createDataFrame([result.as_row()], schema)
    writer = df.write.format("delta").mode("append")
    if target.name:
        writer.saveAsTable(target.name)
    else:
        writer.save(str(target.path))
