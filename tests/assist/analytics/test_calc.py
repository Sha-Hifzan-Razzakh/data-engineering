"""The shared recipe helpers: rounding, percentages, percentiles, parsing."""

from __future__ import annotations

from datetime import UTC, date, datetime

import pytest

from de_assist.analytics.recipe import RecipeParams
from de_assist.analytics.recipes._calc import (
    change_pct,
    day,
    floor_hour,
    month_before,
    pct,
    percentile,
    reference_time,
    round_to,
    ts,
)
from tests.assist.analytics.fakes import result


def test_round_half_up_on_the_decimal_reading() -> None:
    assert round_to(2.675, 2) == 2.68  # binary float would give 2.67
    assert round_to(0.125, 2) == 0.13
    assert round_to(-1.25, 1) == -1.3
    assert round_to(12.34, 1) == 12.3
    assert round_to(None, 2) is None
    assert round_to(float("nan"), 2) is None


def test_pct_and_change_pct() -> None:
    assert pct(1, 3) == 33.33
    assert pct(2, 3) == 66.67
    assert pct(5, 0) is None
    assert pct(None, 4) is None
    assert change_pct(150, 100) == 50.0
    assert change_pct(50, 100) == -50.0
    assert change_pct(-50, -100) == 50.0  # less negative: went up
    assert change_pct(10, 0) is None
    assert change_pct(10, None) is None


def test_percentile_is_linear_between_closest_ranks() -> None:
    xs = [10.0, 20.0, 30.0, 40.0]
    assert percentile(xs, 0.5) == 25.0
    assert percentile(xs, 0.95) == pytest.approx(38.5)  # pos 2.85 -> 30 + 0.85 * 10
    assert percentile(xs, 0) == 10.0
    assert percentile(xs, 1) == 40.0
    assert percentile([7.0], 0.95) == 7.0
    assert percentile([3.0, 1.0, 2.0], 0.5) == 2.0  # sorts first
    assert percentile([], 0.5) is None
    with pytest.raises(ValueError):
        percentile(xs, 1.5)


def test_parsing_iso_cells() -> None:
    assert ts("2026-12-18T01:00:00Z") == datetime(2026, 12, 18, 1, tzinfo=UTC)
    assert ts("2026-12-18T05:00:00+04:00") == datetime(2026, 12, 18, 1, tzinfo=UTC)
    assert ts("2026-12-18T01:00:00") == datetime(2026, 12, 18, 1, tzinfo=UTC)
    assert ts(None) is None
    assert day("2026-12-18") == date(2026, 12, 18)
    assert day("2026-12-18T23:30:00-02:00") == date(2026, 12, 19)  # the UTC date
    assert month_before(date(2026, 1, 1)) == date(2025, 12, 1)
    assert month_before(date(2026, 3, 1)) == date(2026, 2, 1)


def test_reference_time_prefers_as_of_then_the_read_hour() -> None:
    r = result("freshness", analysed_at=datetime(2026, 12, 22, 9, 47, 13, tzinfo=UTC))
    assert reference_time(RecipeParams(), r) == datetime(2026, 12, 22, 9, tzinfo=UTC)
    at = datetime(2026, 12, 1, 12, 30, tzinfo=UTC)
    assert reference_time(RecipeParams(as_of=at), r) == at
    assert floor_hour(datetime(2026, 1, 1, 3, 59, 59, tzinfo=UTC)).minute == 0
