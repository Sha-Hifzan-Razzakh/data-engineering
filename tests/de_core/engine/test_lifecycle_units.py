"""Engine pieces without a pipeline: return-code combination, observation bands, the lock."""

from __future__ import annotations

import pytest

from de_core.engine import combine, is_locked, pipeline_lock
from de_core.errors import LockNotAcquiredError, ReturnCode
from de_core.observe.checks import Observation, band_around, history_band

S, Q, N, B, F = (
    ReturnCode.SUCCESS,
    ReturnCode.SUCCESS_WITH_QUARANTINE,
    ReturnCode.NO_NEW_DATA,
    ReturnCode.QUALITY_THRESHOLD_BREACHED,
    ReturnCode.FAILURE,
)


@pytest.mark.parametrize(
    ("codes", "expected"),
    [
        ([], N),
        ([N, N], N),
        ([S, N], S),
        ([N, Q], Q),
        ([S, Q, B], B),
        ([B, F], F),
    ],
)
def test_run_code_is_the_most_severe_step_code(
    codes: list[ReturnCode], expected: ReturnCode
) -> None:
    assert combine(codes) is expected


def test_volume_band_is_the_seven_run_median_plus_minus_half() -> None:
    assert band_around(100, 0.5) == (50, 150)
    # only the 7 most recent runs count (newest first): median of 10,20,..,70 is 40
    assert history_band([10, 20, 30, 40, 50, 60, 70, 1000, 1000], 0.5) == (20, 60)
    assert history_band([], 0.5) == (None, None)


def test_observation_breaches_outside_its_band() -> None:
    assert Observation("t", "volume", 151, 50, 150).breached
    assert Observation("t", "volume", 49, 50, 150).breached
    assert not Observation("t", "volume", 150, 50, 150).breached
    assert not Observation("t", "volume", 10_000).breached  # no band, never breached
    assert not Observation("t", "volume", None, 0, 1).breached


@pytest.mark.db
def test_pipeline_lock_is_exclusive_and_released(pg_dsn: str) -> None:
    assert not is_locked(pg_dsn, "p")
    with pipeline_lock(pg_dsn, "p"):
        assert is_locked(pg_dsn, "p")
        with pytest.raises(LockNotAcquiredError) as err, pipeline_lock(pg_dsn, "p"):
            pass  # pragma: no cover
        assert err.value.return_code == ReturnCode.NO_NEW_DATA
        with pipeline_lock(pg_dsn, "other"):  # locks are per pipeline
            pass
    assert not is_locked(pg_dsn, "p")
    with pipeline_lock(pg_dsn, "p"):
        pass
