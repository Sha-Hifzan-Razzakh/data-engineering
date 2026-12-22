"""Gold market tables for the P3 treasury lakehouse (E1-PR-23).

Flow on Databricks (task ``gold_market``), for the trade dates the silver task touched:

1. :func:`touched_dates` finds the ``trade_date`` values silver wrote in this run. Only
   those dates are rebuilt; every other partition is left as it is.
2. :func:`trades_for` reads silver for those dates once. The caller caches it, because both
   the minute bars and the daily trade-level aggregates read it.
3. :func:`usd_rates` turns ``silver.fx_rate_daily`` (currency ``USD``) into one AED rate per
   touched date. A date with no rate, or no table at all, falls back to the 3.6725 USD peg
   and is reported in :attr:`GoldResult.peg_dates`. USDT is treated as USD (Overview tab).
4. :func:`ohlcv_minute` builds one bar per symbol and minute: open and close are the first
   and last trades by ``trade_time_us`` then ``trade_id`` (``min_by``/``max_by``), plus
   high, low, volume, quote volume, taker-buy volume, count, VWAP and ``close_aed``. The
   rate table is broadcast to the join.
5. :func:`symbol_daily` rolls minute bars up to one row per symbol and day, adds
   realised volatility over consecutive minute closes, and takes ``buyer_maker_share`` and
   ``trade_id_gaps`` from the trades. Those trade-level aggregates are where BTCUSDT's
   volume skews a shuffle, so they can run as a salted two-stage aggregate
   (:func:`salted_daily_trade_stats`) behind the ``salt_buckets`` switch. The volatility
   window runs on minute bars, at most 1,440 rows per symbol and day, so it isn't skewed.
6. :func:`replace_partitions` writes each table with ``replaceWhere`` on the touched dates,
   so a rerun gives the same rows.
7. :func:`reconcile_g01` checks that minute trade counts in gold sum to the silver count
   per symbol and day (rule G01). Any mismatch returns code 3.

Rules and arithmetic that don't need Spark are plain functions, tested in the main CI.
"""

from __future__ import annotations

import itertools
import math
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal
from enum import IntEnum
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:  # pyspark is an optional extra; import it only where it is used
    from pyspark.sql import Column, DataFrame, SparkSession

    from e1.p3.silver import Target

USD_AED_PEG = Decimal("3.6725")  # AED per USD, fixed peg (Overview tab, Money)
QUOTE_ASSET = "USDT"
PRICE_TYPE = "decimal(20,8)"
QTY_TYPE = "decimal(28,8)"
RATE_TYPE = "decimal(18,8)"
AED_TOTAL_TYPE = "decimal(28,2)"
SHARE_TYPE = "decimal(5,4)"
DAYS_PER_YEAR = 365  # crypto trades every day
MAX_MINUTES_PER_DAY = 1440
DEFAULT_SALT_BUCKETS = 8
GOLD_PARTITION = "trade_date"

OHLCV_MINUTE_COLUMNS: tuple[str, ...] = (
    "symbol",
    "minute_ts",
    "trade_date",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "quote_volume",
    "taker_buy_volume",
    "trade_count",
    "vwap",
    "close_aed",
    "rate_carried_forward",
)
SYMBOL_DAILY_COLUMNS: tuple[str, ...] = (
    "symbol",
    "trade_date",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "quote_volume_usd",
    "quote_volume_aed",
    "vwap_usd",
    "vwap_aed",
    "trade_count",
    "buyer_maker_share",
    "minutes_with_trades",
    "realised_volatility",
    "realised_volatility_annual",
    "trade_id_gaps",
    "rate_carried_forward",
)
DIM_SYMBOL_COLUMNS: tuple[str, ...] = (
    "symbol",
    "base_asset",
    "quote_asset",
    "in_treasury_book",
    "first_trade_date",
    "last_trade_date",
)

# Adaptive query execution settings for the gold job (ADR-020). Skew-join handling splits
# oversized shuffle partitions automatically; salting is the manual fix shown alongside it.
AQE_CONF: Mapping[str, str] = {
    "spark.sql.adaptive.enabled": "true",
    "spark.sql.adaptive.coalescePartitions.enabled": "true",
    "spark.sql.adaptive.skewJoin.enabled": "true",
    "spark.sql.adaptive.skewJoin.skewedPartitionFactor": "5",
    "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": "256MB",
    "spark.sql.adaptive.advisoryPartitionSizeInBytes": "128MB",
    "spark.sql.autoBroadcastJoinThreshold": "64MB",
}


class ReturnCode(IntEnum):
    """Step return codes from the Overview tab.

    Same values as ``de_core.errors.ReturnCode``; kept here because the Spark tasks use the
    shorter name ``QUALITY_THRESHOLD`` for code 3.
    """

    SUCCESS = 0
    SUCCESS_WITH_QUARANTINE = 1
    NO_NEW_DATA = 2
    QUALITY_THRESHOLD = 3
    FAILURE = 4


# ---------------------------------------------------------------------------------------
# Pure rules (no Spark)
# ---------------------------------------------------------------------------------------


def base_asset(symbol: str) -> str:
    """``BTCUSDT`` -> ``BTC``. Every treasury symbol is quoted in USDT."""
    if not symbol.endswith(QUOTE_ASSET) or symbol == QUOTE_ASSET:
        raise ValueError(f"not a {QUOTE_ASSET}-quoted symbol: {symbol!r}")
    return symbol[: -len(QUOTE_ASSET)]


def realised_volatility(closes: Sequence[float]) -> float | None:
    """sqrt(sum of squared log returns between consecutive closes); ``None`` under 2 bars.

    Matches the formula in the P3 columns tab: ``RV_d = sqrt(sum_{i=2..n} ln(c_i/c_{i-1})^2)``.
    """
    if len(closes) < 2:
        return None
    if any(c <= 0 for c in closes):
        raise ValueError("closes must be above zero")
    total = sum(math.log(b / a) ** 2 for a, b in itertools.pairwise(closes))
    return math.sqrt(total)


def annualise(daily_volatility: float | None) -> float | None:
    """Daily realised volatility x sqrt(365); crypto markets trade every day."""
    return None if daily_volatility is None else daily_volatility * math.sqrt(DAYS_PER_YEAR)


def vwap(quote_volume: Decimal, volume: Decimal) -> Decimal:
    """Volume-weighted average price, quantised to 8 decimals."""
    if volume <= 0:
        raise ValueError("volume must be above zero")
    return (quote_volume / volume).quantize(Decimal("0.00000001"))


def to_aed(amount: Decimal, aed_per_usd: Decimal, places: int = 8) -> Decimal:
    """USD (or USDT) amount to AED at the given rate, rounded half-up like Spark decimals."""
    quantum = Decimal(1).scaleb(-places)
    return (amount * aed_per_usd).quantize(quantum)


def replace_where(dates: Iterable[date], column: str = GOLD_PARTITION) -> str:
    """``replaceWhere`` predicate for the touched dates, e.g. ``trade_date IN (DATE'...')``."""
    unique = sorted(set(dates))
    if not unique:
        raise ValueError("no dates to replace")
    listed = ", ".join(f"DATE'{d.isoformat()}'" for d in unique)
    return f"{column} IN ({listed})"


@dataclass(frozen=True)
class CountMismatch:
    """One symbol and day where gold minute counts don't sum to the silver count (G01)."""

    symbol: str
    trade_date: date
    silver_count: int
    gold_count: int


def g01_mismatches(
    silver_counts: Mapping[tuple[str, date], int],
    gold_counts: Mapping[tuple[str, date], int],
) -> list[CountMismatch]:
    """Every symbol and day present on either side whose counts differ, sorted."""
    out: list[CountMismatch] = []
    for key in sorted(set(silver_counts) | set(gold_counts)):
        expected, actual = silver_counts.get(key, 0), gold_counts.get(key, 0)
        if expected != actual:
            out.append(CountMismatch(key[0], key[1], expected, actual))
    return out


def gold_return_code(*, touched: int, mismatches: Sequence[CountMismatch]) -> ReturnCode:
    """2 when silver touched nothing, 3 on any G01 mismatch, else 0."""
    if touched == 0:
        return ReturnCode.NO_NEW_DATA
    if mismatches:
        return ReturnCode.QUALITY_THRESHOLD
    return ReturnCode.SUCCESS


@dataclass
class GoldResult:
    """What one gold build did, for the task log."""

    code: ReturnCode
    dates: list[date]
    minute_rows: int = 0
    daily_rows: int = 0
    mismatches: list[CountMismatch] = field(default_factory=list)
    peg_dates: list[date] = field(default_factory=list)


# ---------------------------------------------------------------------------------------
# Spark helpers
# ---------------------------------------------------------------------------------------


def configure_spark(spark: SparkSession, *, skew_join: bool = True) -> None:
    """Apply :data:`AQE_CONF`; ``skew_join=False`` turns off only skew-join handling."""
    for key, value in AQE_CONF.items():
        spark.conf.set(key, value)
    if not skew_join:
        spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "false")


def touched_dates(silver: DataFrame, run_id: int, symbols: Sequence[str] = ()) -> list[date]:
    """``trade_date`` values silver rows written by ``run_id`` cover, sorted."""
    from pyspark.sql import functions as F

    rows = silver.where(F.col("_run_id") == run_id)
    if symbols:
        rows = rows.where(F.col("symbol").isin(list(symbols)))
    return sorted(r[0] for r in rows.select(GOLD_PARTITION).distinct().collect())


def trades_for(silver: DataFrame, dates: Sequence[date], symbols: Sequence[str] = ()) -> DataFrame:
    """Silver trades for the touched dates (and symbols), the columns gold needs."""
    from pyspark.sql import functions as F

    rows = silver.where(F.col(GOLD_PARTITION).isin(list(dates)))
    if symbols:
        rows = rows.where(F.col("symbol").isin(list(symbols)))
    return rows.select(
        "symbol",
        "trade_id",
        "price",
        "qty",
        "quote_qty",
        "trade_time_us",
        "trade_ts",
        "trade_date",
        "is_buyer_maker",
        "side",
    )


def usd_rates(
    spark: SparkSession, dates: Sequence[date], fx: DataFrame | None = None
) -> tuple[DataFrame, list[date]]:
    """One AED-per-USD rate per touched date, and the dates that fell back to the peg.

    ``fx`` is ``silver.fx_rate_daily`` (columns ``currency``, ``rate_date``,
    ``aed_per_unit``, ``rate_carried_forward``). With no table, or no USD row for a date,
    the date uses :data:`USD_AED_PEG` with ``rate_carried_forward = false``.
    """
    from pyspark.sql import functions as F
    from pyspark.sql.types import DateType, StructField, StructType

    wanted = spark.createDataFrame(
        [(d,) for d in sorted(set(dates))], StructType([StructField("rate_date", DateType())])
    )
    if fx is None:
        rates = wanted.select(
            "rate_date",
            F.lit(str(USD_AED_PEG)).cast(RATE_TYPE).alias("aed_per_unit"),
            F.lit(False).alias("rate_carried_forward"),
            F.lit(True).alias("from_peg"),
        )
    else:
        usd = fx.where(F.col("currency") == "USD").select(
            "rate_date",
            F.col("aed_per_unit").cast(RATE_TYPE).alias("fx_rate"),
            F.col("rate_carried_forward").alias("fx_carried"),
        )
        joined = wanted.join(usd, "rate_date", "left")
        rates = joined.select(
            "rate_date",
            F.coalesce("fx_rate", F.lit(str(USD_AED_PEG)).cast(RATE_TYPE)).alias("aed_per_unit"),
            F.coalesce("fx_carried", F.lit(False)).alias("rate_carried_forward"),
            F.col("fx_rate").isNull().alias("from_peg"),
        )
    peg = sorted(r["rate_date"] for r in rates.where(F.col("from_peg")).collect())
    return rates.drop("from_peg"), peg


def _trade_order(prefix: str = "") -> Column:
    """Order key for first/last trade: ``trade_time_us``, then ``trade_id``."""
    from pyspark.sql import functions as F

    return F.struct(F.col(f"{prefix}trade_time_us"), F.col(f"{prefix}trade_id"))


def _ratio(numerator: str, denominator: str) -> Column:
    """``numerator / denominator`` as DECIMAL(20,8) without Spark's precision loss.

    Dividing two sums (DECIMAL(38,8) each) would cut the result to 6 decimals. Casting to
    DECIMAL(28,8) / DECIMAL(24,8) first leaves 10 decimals before the final cast rounds.
    """
    from pyspark.sql import functions as F

    num = F.col(numerator).cast(QTY_TYPE)
    den = F.col(denominator).cast("decimal(24,8)")
    return (num / den).cast(PRICE_TYPE)


def ohlcv_minute(trades: DataFrame, rates: DataFrame) -> DataFrame:
    """One bar per symbol and minute with at least one trade (P3 columns tab)."""
    from pyspark.sql import functions as F

    order = _trade_order()
    bars = (
        trades.withColumn("minute_ts", F.date_trunc("minute", F.col("trade_ts")))
        # trade_date rides along in the key: it is the trade's own UTC date from silver, so
        # every bar lands in the partition its trades came from (replaceWhere relies on it).
        .groupBy("symbol", GOLD_PARTITION, "minute_ts")
        .agg(
            F.min_by("price", order).alias("open"),
            F.max("price").alias("high"),
            F.min("price").alias("low"),
            F.max_by("price", order).alias("close"),
            F.sum("qty").alias("_volume"),
            F.sum("quote_qty").alias("_quote_volume"),
            F.sum(F.when(F.col("side") == "buy", F.col("qty")).otherwise(F.lit(0))).alias(
                "_taker_buy"
            ),
            F.count(F.lit(1)).alias("trade_count"),
        )
    )
    priced = bars.join(F.broadcast(rates), bars[GOLD_PARTITION] == rates["rate_date"], "left").drop(
        "rate_date"
    )
    return priced.select(
        "symbol",
        "minute_ts",
        GOLD_PARTITION,
        F.col("open").cast(PRICE_TYPE).alias("open"),
        F.col("high").cast(PRICE_TYPE).alias("high"),
        F.col("low").cast(PRICE_TYPE).alias("low"),
        F.col("close").cast(PRICE_TYPE).alias("close"),
        F.col("_volume").cast(QTY_TYPE).alias("volume"),
        F.col("_quote_volume").cast(QTY_TYPE).alias("quote_volume"),
        F.col("_taker_buy").cast(QTY_TYPE).alias("taker_buy_volume"),
        F.col("trade_count").cast("bigint").alias("trade_count"),
        _ratio("_quote_volume", "_volume").alias("vwap"),
        (F.col("close") * F.col("aed_per_unit")).cast(PRICE_TYPE).alias("close_aed"),
        F.coalesce("rate_carried_forward", F.lit(False)).alias("rate_carried_forward"),
    )


def daily_trade_stats(trades: DataFrame) -> DataFrame:
    """``buyer_maker_share`` and ``trade_id_gaps`` per symbol and day, one shuffle."""
    from pyspark.sql import functions as F

    return trades.groupBy("symbol", GOLD_PARTITION).agg(
        F.count(F.lit(1)).alias("_n"),
        F.sum(F.col("is_buyer_maker").cast("long")).alias("_makers"),
        F.min("trade_id").alias("_min_id"),
        F.max("trade_id").alias("_max_id"),
        F.countDistinct("trade_id").alias("_distinct_ids"),
    )


def salted_daily_trade_stats(trades: DataFrame, buckets: int = DEFAULT_SALT_BUCKETS) -> DataFrame:
    """Same result as :func:`daily_trade_stats`, as a salted two-stage aggregate.

    Stage one groups by ``symbol, trade_date, salt`` with ``salt = pmod(hash(trade_id), n)``,
    so one hot symbol-day spreads over ``n`` tasks. Stage two adds the partials. Distinct
    trade ids stay exact: a given id always hashes to the same bucket, so the per-bucket
    distinct sets are disjoint and their counts add up.
    """
    from pyspark.sql import functions as F

    if buckets < 1:
        raise ValueError("buckets must be at least 1")
    salted = trades.withColumn("_salt", F.pmod(F.hash("trade_id"), F.lit(buckets)))
    partial = salted.groupBy("symbol", GOLD_PARTITION, "_salt").agg(
        F.count(F.lit(1)).alias("_n"),
        F.sum(F.col("is_buyer_maker").cast("long")).alias("_makers"),
        F.min("trade_id").alias("_min_id"),
        F.max("trade_id").alias("_max_id"),
        F.countDistinct("trade_id").alias("_distinct_ids"),
    )
    return partial.groupBy("symbol", GOLD_PARTITION).agg(
        F.sum("_n").alias("_n"),
        F.sum("_makers").alias("_makers"),
        F.min("_min_id").alias("_min_id"),
        F.max("_max_id").alias("_max_id"),
        F.sum("_distinct_ids").alias("_distinct_ids"),
    )


def symbol_daily(
    minutes: DataFrame,
    trades: DataFrame,
    rates: DataFrame,
    *,
    salt_buckets: int = 0,
) -> DataFrame:
    """One row per symbol and day from minute bars and trades (P3 columns tab).

    ``salt_buckets`` above 0 runs the trade-level aggregates salted
    (:func:`salted_daily_trade_stats`); 0 runs them as one plain aggregate.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    by_day = Window.partitionBy("symbol", GOLD_PARTITION).orderBy("minute_ts")
    returns = minutes.withColumn("_log_return", F.log(F.col("close") / F.lag("close").over(by_day)))
    rolled = returns.groupBy("symbol", GOLD_PARTITION).agg(
        F.min_by("open", F.col("minute_ts")).alias("open"),
        F.max("high").alias("high"),
        F.min("low").alias("low"),
        F.max_by("close", F.col("minute_ts")).alias("close"),
        F.sum("volume").alias("_volume"),
        F.sum("quote_volume").alias("_quote_volume"),
        F.sum("trade_count").alias("trade_count"),
        F.count(F.lit(1)).alias("minutes_with_trades"),
        F.count("_log_return").alias("_n_returns"),
        F.sum(F.pow("_log_return", 2)).alias("_sum_sq"),
    )
    stats = (
        salted_daily_trade_stats(trades, salt_buckets)
        if salt_buckets > 0
        else daily_trade_stats(trades)
    )
    joined = rolled.join(stats, ["symbol", GOLD_PARTITION], "left")
    priced = joined.join(
        F.broadcast(rates), joined[GOLD_PARTITION] == rates["rate_date"], "left"
    ).drop("rate_date")
    vol = F.when(F.col("_n_returns") > 0, F.sqrt("_sum_sq"))
    vwap_usd = _ratio("_quote_volume", "_volume")
    return priced.select(
        "symbol",
        GOLD_PARTITION,
        F.col("open").cast(PRICE_TYPE).alias("open"),
        F.col("high").cast(PRICE_TYPE).alias("high"),
        F.col("low").cast(PRICE_TYPE).alias("low"),
        F.col("close").cast(PRICE_TYPE).alias("close"),
        F.col("_volume").cast(QTY_TYPE).alias("volume"),
        F.col("_quote_volume").cast(QTY_TYPE).alias("quote_volume_usd"),
        (F.col("_quote_volume") * F.col("aed_per_unit"))
        .cast(AED_TOTAL_TYPE)
        .alias("quote_volume_aed"),
        vwap_usd.alias("vwap_usd"),
        (vwap_usd * F.col("aed_per_unit")).cast(PRICE_TYPE).alias("vwap_aed"),
        F.col("trade_count").cast("bigint").alias("trade_count"),
        (F.col("_makers") / F.col("_n")).cast(SHARE_TYPE).alias("buyer_maker_share"),
        F.col("minutes_with_trades").cast("int").alias("minutes_with_trades"),
        vol.cast("double").alias("realised_volatility"),
        (vol * F.lit(math.sqrt(DAYS_PER_YEAR))).cast("double").alias("realised_volatility_annual"),
        (F.col("_max_id") - F.col("_min_id") + 1 - F.col("_distinct_ids"))
        .cast("bigint")
        .alias("trade_id_gaps"),
        F.coalesce("rate_carried_forward", F.lit(False)).alias("rate_carried_forward"),
    )


def dim_symbol_updates(spark: SparkSession, symbols: Sequence[str], trades: DataFrame) -> DataFrame:
    """Rows for ``gold.dim_symbol``: every configured symbol plus touched-date bounds."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import BooleanType, StringType, StructField, StructType

    configured = spark.createDataFrame(
        [(s, base_asset(s), QUOTE_ASSET, True) for s in symbols],
        StructType(
            [
                StructField("symbol", StringType(), False),
                StructField("base_asset", StringType(), False),
                StructField("quote_asset", StringType(), False),
                StructField("in_treasury_book", BooleanType(), False),
            ]
        ),
    )
    bounds = trades.groupBy("symbol").agg(
        F.min(GOLD_PARTITION).alias("first_trade_date"),
        F.max(GOLD_PARTITION).alias("last_trade_date"),
    )
    return configured.join(bounds, "symbol", "left").select(*DIM_SYMBOL_COLUMNS)


def merge_dim_symbol(spark: SparkSession, updates: DataFrame, target: Target) -> None:
    """Upsert ``gold.dim_symbol``; trade-date bounds only ever widen.

    A symbol dropped from the job parameter keeps its row with ``in_treasury_book = false``.
    """
    from pyspark.sql import functions as F

    if not target.exists(spark):
        target.create(updates)
    table = target.delta(spark)
    configured = [r["symbol"] for r in updates.select("symbol").collect()]
    (
        table.alias("t")
        .merge(updates.alias("s"), "t.symbol = s.symbol")
        .whenMatchedUpdate(
            set={
                "base_asset": "s.base_asset",
                "quote_asset": "s.quote_asset",
                "in_treasury_book": "s.in_treasury_book",
                "first_trade_date": (
                    "CASE WHEN t.first_trade_date IS NULL THEN s.first_trade_date "
                    "WHEN s.first_trade_date IS NULL THEN t.first_trade_date "
                    "ELSE least(t.first_trade_date, s.first_trade_date) END"
                ),
                "last_trade_date": (
                    "CASE WHEN t.last_trade_date IS NULL THEN s.last_trade_date "
                    "WHEN s.last_trade_date IS NULL THEN t.last_trade_date "
                    "ELSE greatest(t.last_trade_date, s.last_trade_date) END"
                ),
            }
        )
        .whenNotMatchedInsertAll()
        .execute()
    )
    if configured:
        table.update(
            condition=~F.col("symbol").isin(configured),
            set={"in_treasury_book": F.lit(False)},
        )


def replace_partitions(
    spark: SparkSession, rows: DataFrame, target: Target, dates: Sequence[date]
) -> int:
    """Overwrite exactly the touched ``trade_date`` values of a gold table; returns rows.

    ``replaceWhere`` swaps those dates atomically in one Delta commit, so a rerun of the
    same dates leaves the same rows and other dates untouched.
    """
    if not dates:
        return 0
    if not target.exists(spark):
        target.create(rows, partition_by=[GOLD_PARTITION])
    writer = (
        rows.write.format("delta").mode("overwrite").option("replaceWhere", replace_where(dates))
    )
    if target.name:
        writer.saveAsTable(target.name)
    else:
        writer.save(str(target.path))
    return int(rows.count())


def reconcile_g01(trades: DataFrame, minutes: DataFrame) -> list[CountMismatch]:
    """Rule G01: gold minute trade counts per symbol and day equal the silver count."""
    from pyspark.sql import functions as F

    silver_counts = {
        (str(r["symbol"]), r[GOLD_PARTITION]): int(r["n"])
        for r in trades.groupBy("symbol", GOLD_PARTITION)
        .agg(F.count(F.lit(1)).alias("n"))
        .collect()
    }
    gold_counts = {
        (str(r["symbol"]), r[GOLD_PARTITION]): int(r["n"])
        for r in minutes.groupBy("symbol", GOLD_PARTITION)
        .agg(F.sum("trade_count").alias("n"))
        .collect()
    }
    return g01_mismatches(silver_counts, gold_counts)


@dataclass(frozen=True)
class GoldTargets:
    """The three gold tables, by name (Databricks) or path (local tests)."""

    ohlcv_minute: Target
    symbol_daily: Target
    dim_symbol: Target


def build_gold(
    spark: SparkSession,
    *,
    silver: DataFrame,
    dates: Sequence[date],
    symbols: Sequence[str],
    targets: GoldTargets,
    fx: DataFrame | None = None,
    salt_buckets: int = 0,
) -> GoldResult:
    """Rebuild gold for the touched dates and run G01; see the module docstring."""
    from pyspark.sql import functions as F

    dates = sorted(set(dates))
    if not dates:
        return GoldResult(code=ReturnCode.NO_NEW_DATA, dates=[])
    trades = trades_for(silver, dates, symbols).cache()
    try:
        rates, peg_dates = usd_rates(spark, dates, fx)
        minutes = ohlcv_minute(trades, rates).cache()
        daily = symbol_daily(minutes, trades, rates, salt_buckets=salt_buckets)
        n_minutes = replace_partitions(spark, minutes, targets.ohlcv_minute, dates)
        n_daily = replace_partitions(spark, daily, targets.symbol_daily, dates)
        merge_dim_symbol(spark, dim_symbol_updates(spark, symbols, trades), targets.dim_symbol)
        written = targets.ohlcv_minute.read(spark).where(F.col(GOLD_PARTITION).isin(dates))
        if symbols:
            written = written.where(F.col("symbol").isin(list(symbols)))
        mismatches = reconcile_g01(trades, written)
        minutes.unpersist()
    finally:
        trades.unpersist()
    return GoldResult(
        code=gold_return_code(touched=len(dates), mismatches=mismatches),
        dates=dates,
        minute_rows=n_minutes,
        daily_rows=n_daily,
        mismatches=mismatches,
        peg_dates=peg_dates,
    )


def summary(result: GoldResult) -> dict[str, Any]:
    """Plain dict for the task log."""
    return {
        "code": int(result.code),
        "dates": [d.isoformat() for d in result.dates],
        "minute_rows": result.minute_rows,
        "daily_rows": result.daily_rows,
        "g01_mismatches": len(result.mismatches),
        "peg_dates": [d.isoformat() for d in result.peg_dates],
    }
