"""E1-PR-22 rule tests that need no Spark (run in the main CI)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from e1.p3 import silver
from e1.p3.silver import FileReconciliation, ReturnCode, SymbolStats


def test_time_unit_rule_ms_and_us_give_the_same_clock_time() -> None:
    ms = silver.normalize_time_us(1_704_067_200_123)  # 2024-01-01 00:00:00.123, milliseconds
    us = silver.normalize_time_us(1_735_689_600_123_456)  # 2025-01-01 00:00:00.123456, micros
    to_dt = lambda v: datetime.fromtimestamp(v / 1_000_000, UTC)  # noqa: E731
    assert to_dt(ms) == datetime(2024, 1, 1, 0, 0, 0, 123_000, UTC)
    assert to_dt(us) == datetime(2025, 1, 1, 0, 0, 0, 123_456, UTC)
    assert to_dt(ms).time().replace(microsecond=0) == to_dt(us).time().replace(microsecond=0)


def test_threshold_cannot_misread_a_real_trade() -> None:
    assert silver.normalize_time_us(silver.MICROS_THRESHOLD) == silver.MICROS_THRESHOLD
    assert (
        silver.normalize_time_us(silver.MICROS_THRESHOLD - 1)
        == (silver.MICROS_THRESHOLD - 1) * 1000
    )
    with pytest.raises(ValueError):
        silver.normalize_time_us(-1)


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("True", True),
        ("False", False),
        (" true ", True),
        ("FALSE", False),
        ("yes", None),
        ("", None),
        (None, None),
    ],
)
def test_parse_bool(text: str | None, expected: bool | None) -> None:
    assert silver.parse_bool(text) is expected


def test_side_follows_buyer_maker() -> None:
    assert silver.side_of(True) == "sell"
    assert silver.side_of(False) == "buy"


def test_period_bounds_month_and_day() -> None:
    assert silver.period_bounds("2024-02") == (
        datetime(2024, 2, 1, tzinfo=UTC),
        datetime(2024, 3, 1, tzinfo=UTC),
    )
    assert silver.period_bounds("2024-12") == (
        datetime(2024, 12, 1, tzinfo=UTC),
        datetime(2025, 1, 1, tzinfo=UTC),
    )
    assert silver.period_bounds("2025-01-31") == (
        datetime(2025, 1, 31, tzinfo=UTC),
        datetime(2025, 2, 1, tzinfo=UTC),
    )
    with pytest.raises(ValueError):
        silver.period_bounds("2025/01")


@pytest.mark.parametrize(
    ("rescued", "drift"),
    [
        (None, False),
        ('{"_c7": "NEW"}', True),
        ('{"time": "abc", "_file_path": "x"}', True),
        ('{"_corrupt_record": "X1,1,1,1,1,True,True"}', False),
        ("not json", False),
    ],
)
def test_drift_detection(rescued: str | None, drift: bool) -> None:
    assert silver.is_drift(rescued) is drift


def test_quarantine_id_is_stable() -> None:
    a = silver.quarantine_id("/v/BTCUSDT-trades-2024-01.csv", "1,0,1,0,1,True,True")
    assert a == silver.quarantine_id("/v/BTCUSDT-trades-2024-01.csv", "1,0,1,0,1,True,True")
    assert a != silver.quarantine_id("/v/BTCUSDT-trades-2024-02.csv", "1,0,1,0,1,True,True")
    assert len(a) == 64


def test_gap_count_reported() -> None:
    assert silver.count_gaps([1, 2, 5]) == 2
    assert silver.count_gaps([7, 8, 9]) == 0
    assert silver.count_gaps([]) == 0
    assert silver.count_gaps([3, 3, 4]) == 0


def test_volume_band_uses_last_seven_medians() -> None:
    assert silver.volume_band([]) is None
    assert silver.volume_band([100.0]) == (50.0, 150.0)
    assert silver.volume_band([1, 1, 1, 100, 100, 100, 100, 100]) == (50.0, 150.0)


def test_freshness_hours() -> None:
    now = datetime(2026, 12, 11, 12, tzinfo=UTC)
    assert silver.freshness_hours(None, now) is None
    assert silver.freshness_hours(datetime(2026, 12, 10, 12), now) == 24.0
    assert silver.freshness_hours(now + timedelta(hours=1), now) == 0.0


def test_observations_flag_stale_symbol_and_volume_outside_band() -> None:
    now = datetime(2026, 12, 11, 12, tzinfo=UTC)
    stats = [
        SymbolStats("BTCUSDT", 100, now - timedelta(hours=10), 0),
        SymbolStats("XRPUSDT", 400, now - timedelta(hours=49), 3),
    ]
    obs = silver.build_observations(9, stats, {"BTCUSDT": [100.0] * 7, "XRPUSDT": [100.0]}, now)
    by = {(o.symbol, o.metric): o for o in obs}
    assert len(obs) == 6
    assert not by["BTCUSDT", "freshness_hours"].breached
    assert by["XRPUSDT", "freshness_hours"].breached  # no new trades for 48 hours
    assert not by["BTCUSDT", "volume"].breached
    assert by["XRPUSDT", "volume"].breached and by["XRPUSDT", "volume"].expected_high == 150.0
    assert by["XRPUSDT", "trade_id_gaps"].breached and by["XRPUSDT", "trade_id_gaps"].value == 3


def test_reconciliation_matches_and_flags_gaps() -> None:
    ok = FileReconciliation("a.csv", 10, 10, 7, 2, 1)
    assert ok.matches
    deleted_line = FileReconciliation("a.csv", 10, 9, 6, 2, 1)
    assert not deleted_line.matches
    silent_loss = FileReconciliation("a.csv", 10, 10, 7, 2, 1, missing_in_silver=1)
    assert not silent_loss.matches
    assert FileReconciliation("a.csv", None, 3, 3, 0, 0).matches  # no ingest-log row


def test_return_code_priority() -> None:
    good = [FileReconciliation("a.csv", 2, 2, 2, 0, 0)]
    bad = [FileReconciliation("a.csv", 3, 2, 2, 0, 0)]
    rc = silver.run_return_code
    assert (
        rc(drift_files=0, reconciliation=good, quarantined=0, bronze_rows=2) is ReturnCode.SUCCESS
    )
    assert (
        rc(drift_files=0, reconciliation=good, quarantined=1, bronze_rows=2)
        is ReturnCode.SUCCESS_WITH_QUARANTINE
    )
    assert (
        rc(drift_files=0, reconciliation=[], quarantined=0, bronze_rows=0) is ReturnCode.NO_NEW_DATA
    )
    assert (
        rc(drift_files=0, reconciliation=bad, quarantined=1, bronze_rows=2)
        is ReturnCode.QUALITY_THRESHOLD
    )
    assert rc(drift_files=1, reconciliation=bad, quarantined=1, bronze_rows=2) is ReturnCode.FAILURE


def test_file_name_mapping() -> None:
    assert silver.csv_to_zip("BTCUSDT-trades-2024-01.csv") == "BTCUSDT-trades-2024-01.zip"
    assert silver.zip_to_csv("BTCUSDT-trades-2024-01.zip") == "BTCUSDT-trades-2024-01.csv"


def test_target_needs_exactly_one_address() -> None:
    with pytest.raises(ValueError):
        silver.Target()
    with pytest.raises(ValueError):
        silver.Target(name="a.b.c", path="/tmp/x")
