"""E1-PR-23 gold tests on local Spark: bars, daily roll-up, AED, salting, G01, reruns.

Silver rows are built directly with the silver column types. Tests that write Delta tables
need the Delta jars (see ``conftest.py``) and skip without them.
"""

from __future__ import annotations

import math
from collections.abc import Iterator
from datetime import UTC, date, datetime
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

from e1.p3 import gold, silver
from e1.p3.gold import ReturnCode

pytestmark = pytest.mark.spark

D1 = date(2024, 1, 1)
D2 = date(2024, 1, 2)
T0 = int(datetime(2024, 1, 1, 0, 0, tzinfo=UTC).timestamp()) * 1_000_000  # micros
MIN = 60_000_000  # one minute in micros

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
FX_SCHEMA = StructType(
    [
        StructField("currency", StringType(), False),
        StructField("rate_date", DateType(), False),
        StructField("aed_per_unit", DecimalType(18, 8), False),
        StructField("rate_carried_forward", BooleanType(), False),
    ]
)

Trade = tuple[str, int, str, str, int, bool]  # symbol, id, price, qty, time_us, buyer_maker


@pytest.fixture(scope="module")
def spark() -> Iterator[SparkSession]:
    session = (
        SparkSession.builder.master("local[2]")
        .appName("e1-pr-23-tests")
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


def silver_df(spark: SparkSession, trades: list[Trade], run_id: int = 7) -> DataFrame:
    rows = [
        (s, i, Decimal(p), Decimal(q), Decimal(p) * Decimal(q), t, m, run_id)
        for s, i, p, q, t, m in trades
    ]
    df = spark.createDataFrame(rows, SILVER_SCHEMA)
    ts = F.timestamp_micros(F.col("trade_time_us"))  # type: ignore[attr-defined]
    return (
        df.withColumn("trade_ts", ts)
        .withColumn("trade_date", F.to_date("trade_ts"))
        .withColumn("side", F.when(F.col("is_buyer_maker"), "sell").otherwise("buy"))
    )


def peg_rates(spark: SparkSession, dates: list[date]) -> DataFrame:
    rates, _ = gold.usd_rates(spark, dates)
    return rates


# Minute 0 of 2024-01-01: trade 3 happens first in time, trades 1 and 2 share the last time
# (tie broken by trade_id, so trade 2 closes). Minute 1 has one trade.
MINUTE = [
    ("BTCUSDT", 3, "100.00", "1.0", T0 + 1_000, False),  # first by time -> open; buy
    ("BTCUSDT", 1, "105.00", "2.0", T0 + 5_000, True),  # high
    ("BTCUSDT", 2, "95.00", "1.0", T0 + 5_000, False),  # same time, higher id -> close; low
    ("BTCUSDT", 4, "110.00", "1.0", T0 + MIN + 10, True),
]


def test_ohlc_on_a_hand_built_minute(spark: SparkSession) -> None:
    trades = silver_df(spark, MINUTE)
    bars = gold.ohlcv_minute(trades, peg_rates(spark, [D1])).orderBy("minute_ts").collect()
    first = bars[0].asDict()
    assert first["minute_ts"].replace(tzinfo=UTC) == datetime(2024, 1, 1, 0, 0, tzinfo=UTC)
    assert first["trade_date"] == D1
    assert first["open"] == Decimal("100.00000000")
    assert first["high"] == Decimal("105.00000000")
    assert first["low"] == Decimal("95.00000000")
    assert first["close"] == Decimal("95.00000000")
    assert first["volume"] == Decimal("4.00000000")
    assert first["quote_volume"] == Decimal("405.00000000")  # 100 + 210 + 95
    assert first["taker_buy_volume"] == Decimal("2.00000000")  # trades 3 and 2 are buys
    assert first["trade_count"] == 3
    assert first["vwap"] == Decimal("101.25000000")
    assert first["close_aed"] == Decimal("348.88750000")  # 95 x 3.6725
    assert first["rate_carried_forward"] is False
    assert len(bars) == 2 and bars[1]["open"] == bars[1]["close"] == Decimal("110.00000000")
    assert tuple(gold.ohlcv_minute(trades, peg_rates(spark, [D1])).columns) == (
        gold.OHLCV_MINUTE_COLUMNS
    )


def _random_day(symbol: str, seed: int, n: int, start_id: int = 1) -> list[Trade]:
    import random

    rnd = random.Random(seed)
    price = 100.0
    out: list[Trade] = []
    for i in range(n):
        price = max(1.0, price * (1 + rnd.uniform(-0.002, 0.002)))
        t = T0 + rnd.randrange(0, 90) * MIN + rnd.randrange(0, MIN)
        out.append(
            (
                symbol,
                start_id + i,
                f"{price:.2f}",
                f"{rnd.uniform(0.01, 2):.4f}",
                t,
                rnd.random() < 0.4,
            )
        )
    return out


def _reference_daily(trades: list[Trade]) -> dict[str, float]:
    """Pure-Python reference: VWAP and volatility from minute closes."""
    by_minute: dict[int, list[Trade]] = {}
    for tr in trades:
        by_minute.setdefault((tr[4] - T0) // MIN, []).append(tr)
    closes = []
    for minute in sorted(by_minute):
        last = max(by_minute[minute], key=lambda tr: (tr[4], tr[1]))
        closes.append(float(Decimal(last[2])))
    quote = sum(Decimal(p) * Decimal(q) for _, _, p, q, _, _ in trades)
    volume = sum(Decimal(q) for _, _, _, q, _, _ in trades)
    rv = gold.realised_volatility(closes)
    assert rv is not None
    return {
        "vwap": float(gold.vwap(quote, volume)),
        "rv": rv,
        "minutes": float(len(closes)),
        "makers": sum(1 for tr in trades if tr[5]) / len(trades),
    }


def test_vwap_and_volatility_match_a_pure_python_reference(spark: SparkSession) -> None:
    raw = _random_day("ETHUSDT", seed=42, n=400)
    trades = silver_df(spark, raw)
    rates = peg_rates(spark, [D1])
    minutes = gold.ohlcv_minute(trades, rates)
    row = gold.symbol_daily(minutes, trades, rates).collect()[0]
    ref = _reference_daily(raw)
    assert float(row["vwap_usd"]) == pytest.approx(ref["vwap"], abs=1e-8)
    assert row["realised_volatility"] == pytest.approx(ref["rv"], rel=1e-9)
    assert row["realised_volatility_annual"] == pytest.approx(ref["rv"] * math.sqrt(365))
    assert row["minutes_with_trades"] == ref["minutes"]
    assert float(row["buyer_maker_share"]) == pytest.approx(ref["makers"], abs=5e-5)
    assert row["trade_count"] == 400 and row["trade_id_gaps"] == 0
    assert row["vwap_aed"] == (row["vwap_usd"] * gold.USD_AED_PEG).quantize(Decimal("1e-8"))
    assert tuple(gold.symbol_daily(minutes, trades, rates).columns) == gold.SYMBOL_DAILY_COLUMNS


def test_one_bar_day_has_null_volatility_and_gaps_are_counted(spark: SparkSession) -> None:
    trades = silver_df(
        spark,
        [("SOLUSDT", 1, "10", "1", T0 + 1, False), ("SOLUSDT", 5, "11", "1", T0 + 2, True)],
    )
    rates = peg_rates(spark, [D1])
    row = gold.symbol_daily(gold.ohlcv_minute(trades, rates), trades, rates).collect()[0]
    assert row["minutes_with_trades"] == 1
    assert row["realised_volatility"] is None and row["realised_volatility_annual"] is None
    assert row["trade_id_gaps"] == 3  # ids 2, 3, 4 missing


def test_aed_uses_the_fx_rate_or_the_peg(spark: SparkSession) -> None:
    fx = spark.createDataFrame(
        [
            ("USD", D1, Decimal("3.67250000"), False),
            ("CZK", D1, Decimal("0.15000000"), False),
            ("USD", D2, Decimal("3.70000000"), True),
        ],
        FX_SCHEMA,
    )
    rates, peg = gold.usd_rates(spark, [D1, D2, date(2024, 1, 3)], fx)
    got = {r["rate_date"]: (r["aed_per_unit"], r["rate_carried_forward"]) for r in rates.collect()}
    assert got[D2] == (Decimal("3.70000000"), True)
    assert got[date(2024, 1, 3)] == (Decimal("3.67250000"), False)
    assert peg == [date(2024, 1, 3)]
    _, all_peg = gold.usd_rates(spark, [D1, D2])
    assert all_peg == [D1, D2]

    day2 = [("BTCUSDT", 9, "100", "1", T0 + 24 * 60 * MIN + 5, False)]
    trades = silver_df(spark, day2)
    bar = gold.ohlcv_minute(trades, rates).collect()[0]
    assert bar["trade_date"] == D2
    assert bar["close_aed"] == Decimal("370.00000000") and bar["rate_carried_forward"] is True


def test_salted_daily_aggregates_equal_unsalted(spark: SparkSession) -> None:
    # A repeated trade id (silver never holds one) checks that distinct counts stay exact:
    # the same id always lands in the same salt bucket.
    raw = [
        *_random_day("BTCUSDT", 1, 600),
        *_random_day("ETHUSDT", 2, 50, start_id=10_000),
        ("BTCUSDT", 5, "100.00", "1.0", T0 + 7, True),
    ]
    trades = silver_df(spark, raw)
    rates = peg_rates(spark, [D1])
    minutes = gold.ohlcv_minute(trades, rates)
    plain = gold.symbol_daily(minutes, trades, rates, salt_buckets=0).orderBy("symbol").collect()
    for buckets in (1, 3, 16):
        salted = (
            gold.symbol_daily(minutes, trades, rates, salt_buckets=buckets)
            .orderBy("symbol")
            .collect()
        )
        assert [r.asDict() for r in salted] == [r.asDict() for r in plain]
    with pytest.raises(ValueError):
        gold.salted_daily_trade_stats(trades, 0)


def test_g01_mismatch_returns_3(spark: SparkSession) -> None:
    trades = silver_df(spark, MINUTE)
    minutes = gold.ohlcv_minute(trades, peg_rates(spark, [D1]))
    assert gold.reconcile_g01(trades, minutes) == []
    broken = minutes.withColumn(
        "trade_count",
        F.when(F.col("trade_count") == 3, F.lit(2)).otherwise(F.col("trade_count")),
    )
    mismatches = gold.reconcile_g01(trades, broken)
    assert len(mismatches) == 1 and mismatches[0].silver_count == 4
    assert mismatches[0].gold_count == 3
    assert gold.gold_return_code(touched=1, mismatches=mismatches) is ReturnCode.QUALITY_THRESHOLD


def test_touched_dates_come_from_this_run(spark: SparkSession) -> None:
    old = silver_df(spark, [("BTCUSDT", 1, "1", "1", T0, False)], run_id=1)
    new = silver_df(spark, [("BTCUSDT", 2, "1", "1", T0 + 24 * 60 * MIN, False)], run_id=2)
    both = old.unionByName(new)
    assert gold.touched_dates(both, 2) == [D2]
    assert gold.touched_dates(both, 2, ["ETHUSDT"]) == []
    assert gold.dim_symbol_updates(spark, ["BTCUSDT", "XRPUSDT"], both).count() == 2


def _targets(root: Path) -> gold.GoldTargets:
    return gold.GoldTargets(
        ohlcv_minute=silver.Target(path=str(root / "ohlcv_minute")),
        symbol_daily=silver.Target(path=str(root / "symbol_daily")),
        dim_symbol=silver.Target(path=str(root / "dim_symbol")),
    )


def _snapshot(spark: SparkSession, target: silver.Target) -> list[dict[str, object]]:
    return [
        r.asDict() for r in target.read(spark).orderBy(*target.read(spark).columns[:2]).collect()
    ]


def test_rerun_of_touched_dates_is_idempotent(delta: SparkSession, tmp_path: Path) -> None:
    spark = delta
    day1 = _random_day("BTCUSDT", 3, 120)
    day2 = [
        (s, i + 1000, p, q, t + 24 * 60 * MIN, m)
        for s, i, p, q, t, m in _random_day("BTCUSDT", 4, 80)
    ]
    trades = silver_df(spark, day1 + day2)
    targets = _targets(tmp_path)
    first = gold.build_gold(
        spark, silver=trades, dates=[D1, D2], symbols=["BTCUSDT"], targets=targets
    )
    assert first.code is ReturnCode.SUCCESS and first.mismatches == []
    assert first.peg_dates == [D1, D2]
    minutes_before = _snapshot(spark, targets.ohlcv_minute)
    daily_before = _snapshot(spark, targets.symbol_daily)

    again = gold.build_gold(spark, silver=trades, dates=[D2], symbols=["BTCUSDT"], targets=targets)
    assert again.code is ReturnCode.SUCCESS
    assert _snapshot(spark, targets.ohlcv_minute) == minutes_before
    assert _snapshot(spark, targets.symbol_daily) == daily_before
    assert targets.symbol_daily.read(spark).count() == 2

    dim = {r["symbol"]: r for r in targets.dim_symbol.read(spark).collect()}
    assert dim["BTCUSDT"]["first_trade_date"] == D1 and dim["BTCUSDT"]["last_trade_date"] == D2
    assert dim["BTCUSDT"]["base_asset"] == "BTC" and dim["BTCUSDT"]["in_treasury_book"] is True

    gold.build_gold(spark, silver=trades, dates=[D1], symbols=["ETHUSDT"], targets=targets)
    dim = {r["symbol"]: r for r in targets.dim_symbol.read(spark).collect()}
    assert dim["BTCUSDT"]["in_treasury_book"] is False  # dropped from the job parameter
    assert dim["BTCUSDT"]["last_trade_date"] == D2  # bounds never shrink
    assert dim["ETHUSDT"]["first_trade_date"] is None  # configured, no trades yet


def test_no_touched_dates_returns_2(delta: SparkSession, tmp_path: Path) -> None:
    result = gold.build_gold(
        delta,
        silver=silver_df(delta, MINUTE),
        dates=[],
        symbols=["BTCUSDT"],
        targets=_targets(tmp_path),
    )
    assert result.code is ReturnCode.NO_NEW_DATA
