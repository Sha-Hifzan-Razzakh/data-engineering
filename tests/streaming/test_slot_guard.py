import psycopg
import pytest

from streaming.slot_guard import (
    MB,
    Level,
    SlotSample,
    Thresholds,
    classify,
    evaluate,
    run,
    worst,
)

T = Thresholds(warn_bytes=100 * MB, critical_bytes=300 * MB)


def sample(size_mb: int, active: bool = True) -> SlotSample:
    return SlotSample("debezium_e1bank", active, size_mb * MB, "0/16B3748")


@pytest.mark.parametrize(
    ("size_mb", "active", "expected"),
    [
        (10, True, Level.OK),
        (100, True, Level.WARN),
        (299, True, Level.WARN),
        (300, True, Level.CRITICAL),
        (10, False, Level.WARN),
        (500, False, Level.CRITICAL),
    ],
)
def test_classify(size_mb: int, active: bool, expected: Level) -> None:
    assert classify(sample(size_mb, active), T).level is expected


def test_inactive_slot_can_be_ok_when_configured() -> None:
    lenient = Thresholds(100 * MB, 300 * MB, inactive_is_warn=False)
    assert classify(sample(10, active=False), lenient).level is Level.OK


def test_worst_level() -> None:
    statuses = evaluate([sample(10), sample(150), sample(10, active=False)], T)
    assert worst(statuses) is Level.WARN
    assert worst(evaluate([sample(400)], T)) is Level.CRITICAL
    assert worst([]) is Level.OK


def test_thresholds_must_be_ordered() -> None:
    with pytest.raises(ValueError):
        Thresholds(warn_bytes=300 * MB, critical_bytes=100 * MB)


@pytest.mark.db
def test_run_records_samples(pg_dsn: str) -> None:
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        logical = conn.execute("SHOW wal_level").fetchone() == ("logical",)
        if logical:
            conn.execute("SELECT pg_create_logical_replication_slot('guard_test', 'pgoutput')")
    try:
        statuses = run(pg_dsn, T)
        with psycopg.connect(pg_dsn) as conn:
            rows = conn.execute(
                "SELECT slot_name, active, level FROM ctl.replication_slot"
            ).fetchall()
        if logical:
            assert [s.sample.slot_name for s in statuses] == ["guard_test"]
            # No consumer is attached, so the guard warns about an idle slot.
            assert rows == [("guard_test", False, "warn")]
        else:
            assert statuses == [] and rows == []
    finally:
        if logical:
            with psycopg.connect(pg_dsn, autocommit=True) as conn:
                conn.execute("SELECT pg_drop_replication_slot('guard_test')")
