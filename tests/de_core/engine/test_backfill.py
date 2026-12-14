"""Backfill tracking (ctl.backfill) and table-level MERGE locks under parallel intervals."""

from __future__ import annotations

import itertools
import threading
import time
from collections.abc import Iterator
from datetime import UTC, date, datetime
from typing import Any

import psycopg
import pytest
from typer.testing import CliRunner

from de_core.cli import app
from de_core.engine.backfill import (
    count_duplicates,
    create_backfill,
    failed_intervals,
    get_status,
    plan_intervals,
    run_backfill,
    status_for,
    verify,
)
from de_core.errors import ConfigError, ReturnCode
from de_core.state.locks import lock_tables, table_lock_held, table_lock_key
from de_core.state.migrate import upgrade


def test_plan_intervals_are_dubai_days_in_utc() -> None:
    days = plan_intervals(date(2026, 9, 1), date(2026, 9, 3))
    assert len(days) == 3
    assert days[0] == (
        datetime(2026, 8, 31, 20, tzinfo=UTC),
        datetime(2026, 9, 1, 20, tzinfo=UTC),
    )
    assert all(e - s == days[0][1] - days[0][0] for s, e in days)
    with pytest.raises(ConfigError):
        plan_intervals(date(2026, 9, 3), date(2026, 9, 1))


def test_return_codes_map_to_interval_status() -> None:
    assert status_for(ReturnCode.SUCCESS) == "succeeded"
    assert status_for(ReturnCode.SUCCESS_WITH_QUARANTINE) == "succeeded"
    assert status_for(ReturnCode.NO_NEW_DATA) == "no_new_data"
    assert status_for(ReturnCode.QUALITY_THRESHOLD_BREACHED) == "failed"
    assert status_for(ReturnCode.FAILURE) == "failed"


def test_lock_key_is_normalised() -> None:
    assert table_lock_key(' Silver."Complaint" ') == "de_core.merge:silver.complaint"


# --------------------------------------------------------------------------- database


@pytest.fixture
def dsn(pg_dsn: str) -> Iterator[str]:
    upgrade(pg_dsn)
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        conn.execute("CREATE TABLE stage.bf_t (k int, v text)")
        conn.execute(
            "CREATE TABLE silver.bf_t (k int PRIMARY KEY, v text, loaded_by text, n int DEFAULT 1)"
        )
    yield pg_dsn


def _create(dsn: str, days: int = 3, max_parallel: int = 3) -> int:
    with psycopg.connect(dsn, autocommit=True) as conn:
        return create_backfill(
            conn,
            dag_id="e1_test_daily",
            from_date=date(2026, 9, 1),
            to_date=date(2026, 9, days),
            requested_by="pytest",
            max_parallel=max_parallel,
        )


@pytest.mark.db
def test_backfill_records_one_success_per_interval(dsn: str) -> None:
    bid = _create(dsn)
    seen: list[tuple[str, str]] = []

    def task(interval_start: str, interval_end: str, **_: Any) -> int:
        seen.append((interval_start, interval_end))
        return 0

    status = run_backfill(dsn, bid, task)
    assert status.status == "succeeded"
    assert (status.intervals_total, status.intervals_succeeded, status.intervals_failed) == (
        3,
        3,
        0,
    )
    assert [i.status for i in status.intervals] == ["succeeded"] * 3
    assert len(seen) == 3 and len(set(seen)) == 3


@pytest.mark.db
def test_failed_interval_is_listed_for_rerun(dsn: str) -> None:
    bid = _create(dsn)
    days = plan_intervals(date(2026, 9, 1), date(2026, 9, 3))
    bad_raise, bad_code = days[0][0].isoformat(), days[2][0].isoformat()

    def flaky(interval_start: str, **_: Any) -> int:
        if interval_start == bad_raise:
            raise RuntimeError("source timed out")
        return 3 if interval_start == bad_code else 2

    status = run_backfill(dsn, bid, flaky)
    assert status.status == "partial"
    assert (status.intervals_succeeded, status.intervals_failed) == (1, 2)
    by_start = {i.interval_start: i for i in status.intervals}
    assert by_start[days[0][0]].error and "source timed out" in by_start[days[0][0]].error
    assert by_start[days[1][0]].status == "no_new_data"
    assert by_start[days[2][0]].return_code == 3
    with psycopg.connect(dsn) as conn:
        assert failed_intervals(conn, bid) == [days[0], days[2]]

    rerun: list[str] = []

    def fixed(interval_start: str, **_: Any) -> int:
        rerun.append(interval_start)
        return 0

    status = run_backfill(dsn, bid, fixed, only_failed=True)
    assert sorted(rerun) == sorted([bad_raise, bad_code])  # only the failed ones ran again
    assert status.status == "succeeded" and status.intervals_failed == 0


@pytest.mark.db
def test_never_more_than_max_parallel_at_once(dsn: str) -> None:
    bid = _create(dsn, days=7, max_parallel=3)
    active, peak, guard = 0, 0, threading.Lock()

    def task(**_: Any) -> int:
        nonlocal active, peak
        with guard:
            active += 1
            peak = max(peak, active)
        time.sleep(0.15)
        with guard:
            active -= 1
        return 0

    status = run_backfill(dsn, bid, task)
    assert status.intervals_succeeded == 7
    assert peak == 3


@pytest.mark.db
def test_lock_tables_needs_a_transaction(dsn: str) -> None:
    with psycopg.connect(dsn, autocommit=True) as conn:
        with pytest.raises(RuntimeError):
            lock_tables(conn, ["silver.bf_t"])
        with conn.transaction():
            lock_tables(conn, ["silver.bf_t"])
            assert table_lock_held(dsn, "silver.bf_t")
        assert not table_lock_held(dsn, "silver.bf_t")  # released at commit


@pytest.mark.db
def test_three_parallel_intervals_never_interleave_merges_and_leave_no_duplicates(
    dsn: str,
) -> None:
    """Each interval stages overlapping keys in the SHARED stage table and MERGEs them.

    Without the table lock, the stage TRUNCATE/INSERT of one interval would interleave with
    another's MERGE. With it, each interval's stage-to-MERGE window is exclusive.
    """
    bid = _create(dsn, days=3, max_parallel=3)
    windows: list[tuple[float, float, str]] = []
    guard = threading.Lock()
    waiting_seen = threading.Event()

    def task(interval_start: str, dsn: str, **_: Any) -> int:
        day = int(interval_start[8:10])
        keys = range(day * 10, day * 10 + 20)  # consecutive intervals overlap by 10 keys
        with psycopg.connect(dsn, autocommit=True) as conn, conn.transaction():
            lock_tables(conn, ["silver.bf_t"])
            entered = time.monotonic()
            conn.execute("TRUNCATE stage.bf_t")
            with conn.cursor() as cur:
                cur.executemany(
                    "INSERT INTO stage.bf_t (k, v) VALUES (%s, %s)",
                    [(k, f"v{k}") for k in keys],
                )
            # Look for other intervals queued on this table's lock while we hold it.
            with psycopg.connect(dsn, autocommit=True) as probe:
                row = probe.execute(
                    "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted"
                ).fetchone()
                if row and row[0]:
                    waiting_seen.set()
            time.sleep(0.25)
            conn.execute(
                "MERGE INTO silver.bf_t t USING stage.bf_t s ON t.k = s.k"
                " WHEN MATCHED THEN UPDATE SET v = s.v, loaded_by = %(i)s, n = t.n + 1"
                " WHEN NOT MATCHED THEN INSERT (k, v, loaded_by) VALUES (s.k, s.v, %(i)s)",
                {"i": interval_start},
            )
            left = time.monotonic()
        with guard:
            windows.append((entered, left, interval_start))
        return 0

    status = run_backfill(dsn, bid, task, task_params={"dsn": dsn})
    assert status.intervals_succeeded == 3

    windows.sort()
    for (_, left, _a), (entered, _, _b) in itertools.pairwise(windows):
        assert entered >= left - 0.01, "two intervals were inside stage+MERGE at the same time"
    assert waiting_seen.is_set(), "no interval ever queued on the lock"

    with psycopg.connect(dsn, autocommit=True) as conn:
        assert count_duplicates(conn, "silver.bf_t", ["k"]) == 0
        # every key of every interval landed: union of the three ranges
        row = conn.execute("SELECT count(*), min(k), max(k) FROM silver.bf_t").fetchone()
        assert row is not None
        keys = set()
        for _, _, start in windows:
            day = int(start[8:10])
            keys.update(range(day * 10, day * 10 + 20))
        assert row[0] == len(keys)
        assert verify(conn, bid, [("silver.bf_t", ["k"])]) == 0
        assert get_status(conn, bid).duplicate_keys == 0


@pytest.mark.db
def test_count_duplicates_finds_repeated_keys(dsn: str) -> None:
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("INSERT INTO stage.bf_t VALUES (1, 'a'), (1, 'b'), (2, 'c'), (2, 'd')")
        assert count_duplicates(conn, "stage.bf_t", ["k"]) == 2
        assert count_duplicates(conn, "stage.bf_t", ["k", "v"]) == 0


@pytest.mark.db
def test_cli_create_record_status_list_verify(dsn: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("E1BANK_DSN", dsn)
    runner = CliRunner()
    out = runner.invoke(
        app,
        [
            "backfill",
            "create",
            "--dag-id",
            "e1_cfpb_daily",
            "--from-date",
            "2026-09-01",
            "--to-date",
            "2026-09-02",
            "--requested-by",
            "pytest",
        ],
    )
    assert out.exit_code == 0, out.output
    assert "airflow backfill create --dag-id e1_cfpb_daily" in out.output
    assert "--max-active-runs 3" in out.output
    bid = out.output.split()[1]
    first = plan_intervals(date(2026, 9, 1), date(2026, 9, 2))[0][0].isoformat()
    out = runner.invoke(
        app,
        [
            "backfill",
            "record",
            bid,
            "--interval-start",
            first,
            "--return-code",
            "4",
            "--error",
            "boom",
        ],
    )
    assert out.exit_code == 0 and "failed" in out.output
    out = runner.invoke(app, ["backfill", "status", bid])
    assert out.exit_code == 0 and "1 failed" in out.output and "boom" in out.output
    out = runner.invoke(app, ["backfill", "list", "--dag-id", "e1_cfpb_daily"])
    assert out.exit_code == 0 and f"backfill {bid} e1_cfpb_daily" in out.output
    out = runner.invoke(app, ["backfill", "verify", bid, "--table", "silver.bf_t:k"])
    assert out.exit_code == 0 and "duplicate natural keys: 0" in out.output
    out = runner.invoke(app, ["backfill", "verify", bid, "--table", "silver.bf_t"])
    assert out.exit_code != 0
