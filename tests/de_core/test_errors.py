from __future__ import annotations

import pytest

from de_core.errors import (
    ConfigError,
    Deadline,
    ErrorClass,
    LockNotAcquiredError,
    PermanentSourceError,
    QualityThresholdError,
    RetryPolicy,
    ReturnCode,
    TransientSourceError,
    classify,
    retry,
)


def test_return_codes_match_overview() -> None:
    assert [c.value for c in ReturnCode] == [0, 1, 2, 3, 4]
    assert QualityThresholdError.return_code is ReturnCode.QUALITY_THRESHOLD_BREACHED
    assert LockNotAcquiredError.return_code is ReturnCode.NO_NEW_DATA


@pytest.mark.parametrize(
    ("exc", "expected"),
    [
        (TransientSourceError("429"), ErrorClass.TRANSIENT),
        (PermanentSourceError("404"), ErrorClass.PERMANENT),
        (ConfigError("bad yaml"), ErrorClass.CONFIG),
        (QualityThresholdError("2% quarantined"), ErrorClass.DATA),
        (TimeoutError(), ErrorClass.TRANSIENT),
        (ConnectionResetError(), ErrorClass.TRANSIENT),
        (ValueError("x"), ErrorClass.PERMANENT),
    ],
)
def test_classify(exc: BaseException, expected: ErrorClass) -> None:
    assert classify(exc) is expected


def test_retry_stops_after_n_tries_with_growing_waits() -> None:
    waits: list[float] = []
    calls = {"n": 0}

    @retry(RetryPolicy(max_attempts=4, base_delay=1.0, jitter=0.0), sleep=waits.append)
    def flaky() -> None:
        calls["n"] += 1
        raise TransientSourceError("503")

    with pytest.raises(TransientSourceError):
        flaky()
    assert calls["n"] == 4
    assert waits == [1.0, 2.0, 4.0]


def test_retry_succeeds_after_transient_failures() -> None:
    attempts: list[int] = []
    calls = {"n": 0}

    @retry(
        RetryPolicy(max_attempts=3, base_delay=0.5, jitter=0.0),
        on_retry=lambda attempt, exc, wait: attempts.append(attempt),
        sleep=lambda _: None,
    )
    def eventually() -> str:
        calls["n"] += 1
        if calls["n"] < 3:
            raise TimeoutError
        return "ok"

    assert eventually() == "ok"
    assert attempts == [1, 2]


def test_non_retryable_errors_raise_immediately() -> None:
    waits: list[float] = []
    calls = {"n": 0}

    @retry(RetryPolicy(max_attempts=5), sleep=waits.append)
    def broken() -> None:
        calls["n"] += 1
        raise PermanentSourceError("404")

    with pytest.raises(PermanentSourceError):
        broken()
    assert calls["n"] == 1
    assert waits == []


def test_retry_on_explicit_types() -> None:
    calls = {"n": 0}

    @retry(RetryPolicy(max_attempts=2), retry_on=(KeyError,), sleep=lambda _: None)
    def lookup() -> None:
        calls["n"] += 1
        raise KeyError("k")

    with pytest.raises(KeyError):
        lookup()
    assert calls["n"] == 2


def test_backoff_is_capped_and_jittered() -> None:
    policy = RetryPolicy(base_delay=10, max_delay=30, multiplier=3, jitter=0.1)
    assert 30 <= policy.delay(5) <= 33


def test_timeout_raises() -> None:
    now = {"t": 100.0}
    deadline = Deadline(5, clock=lambda: now["t"])
    deadline.check("extract")
    now["t"] = 106.0
    assert deadline.expired
    assert deadline.remaining() == 0.0
    with pytest.raises(TimeoutError, match="extract exceeded its 5s deadline"):
        deadline.check("extract")
