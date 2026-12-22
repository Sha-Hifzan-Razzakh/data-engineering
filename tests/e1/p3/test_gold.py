"""E1-PR-23 gold arithmetic that needs no Spark (runs in the main CI)."""

from __future__ import annotations

import math
from datetime import date
from decimal import Decimal

import pytest

from e1.p3 import gold
from e1.p3.gold import CountMismatch, ReturnCode


def test_base_asset_strips_usdt() -> None:
    assert gold.base_asset("BTCUSDT") == "BTC"
    assert gold.base_asset("XRPUSDT") == "XRP"
    with pytest.raises(ValueError):
        gold.base_asset("BTCEUR")
    with pytest.raises(ValueError):
        gold.base_asset("USDT")


def test_realised_volatility_matches_the_formula() -> None:
    closes = [100.0, 101.0, 99.5, 102.0]
    expected = math.sqrt(
        math.log(101 / 100) ** 2 + math.log(99.5 / 101) ** 2 + math.log(102 / 99.5) ** 2
    )
    assert gold.realised_volatility(closes) == pytest.approx(expected)
    assert gold.annualise(expected) == pytest.approx(expected * math.sqrt(365))


def test_realised_volatility_is_null_under_two_bars() -> None:
    assert gold.realised_volatility([]) is None
    assert gold.realised_volatility([100.0]) is None
    assert gold.annualise(None) is None
    assert gold.realised_volatility([100.0, 100.0]) == 0.0
    with pytest.raises(ValueError):
        gold.realised_volatility([100.0, 0.0])


def test_vwap_and_aed() -> None:
    assert gold.vwap(Decimal("300"), Decimal("3")) == Decimal("100.00000000")
    with pytest.raises(ValueError):
        gold.vwap(Decimal("1"), Decimal("0"))
    assert gold.to_aed(Decimal("100"), gold.USD_AED_PEG) == Decimal("367.25000000")
    assert gold.to_aed(Decimal("1.005"), Decimal("1"), places=2) == Decimal("1.00")


def test_replace_where_lists_sorted_unique_dates() -> None:
    clause = gold.replace_where([date(2024, 1, 2), date(2024, 1, 1), date(2024, 1, 2)])
    assert clause == "trade_date IN (DATE'2024-01-01', DATE'2024-01-02')"
    with pytest.raises(ValueError):
        gold.replace_where([])


def test_g01_mismatch_returns_code_3() -> None:
    d = date(2024, 1, 1)
    silver = {("BTCUSDT", d): 10, ("ETHUSDT", d): 4}
    assert gold.g01_mismatches(silver, dict(silver)) == []
    assert gold.gold_return_code(touched=1, mismatches=[]) is ReturnCode.SUCCESS
    gold_counts = {("BTCUSDT", d): 9}
    mismatches = gold.g01_mismatches(silver, gold_counts)
    assert mismatches == [CountMismatch("BTCUSDT", d, 10, 9), CountMismatch("ETHUSDT", d, 4, 0)]
    assert gold.gold_return_code(touched=1, mismatches=mismatches) is ReturnCode.QUALITY_THRESHOLD
    assert gold.gold_return_code(touched=0, mismatches=[]) is ReturnCode.NO_NEW_DATA


def test_gold_columns_follow_the_p3_columns_tab() -> None:
    assert gold.OHLCV_MINUTE_COLUMNS[:3] == ("symbol", "minute_ts", "trade_date")
    assert "realised_volatility_annual" in gold.SYMBOL_DAILY_COLUMNS
    assert gold.DIM_SYMBOL_COLUMNS[0] == "symbol"
    assert gold.AQE_CONF["spark.sql.adaptive.skewJoin.enabled"] == "true"


def test_summary_is_plain() -> None:
    result = gold.GoldResult(code=ReturnCode.SUCCESS, dates=[date(2024, 1, 1)], minute_rows=3)
    out = gold.summary(result)
    assert out["code"] == 0 and out["dates"] == ["2024-01-01"] and out["minute_rows"] == 3
