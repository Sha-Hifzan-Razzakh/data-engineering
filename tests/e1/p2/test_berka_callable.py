"""``e1.p2.berka``: one replay day per data interval, then one P1 engine run."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import psycopg
import pytest

from de_core.errors import ReturnCode
from de_core.state import migrate
from e1.p1.gold_dims import load_fx
from e1.p2 import berka
from e1.replay import engine
from tests.de_core.silver.conftest import FIXTURES, p1
from tests.e1.p1.ecb_synth import write_synthetic_ecb

pytestmark = pytest.mark.db


@dataclass
class Bank:
    dsn: str
    start_clock: date


def one(dsn: str, query: str, params: Any = None) -> Any:
    with psycopg.connect(dsn) as conn:
        row = conn.execute(query, params).fetchone()
    assert row is not None
    return row[0] if len(row) == 1 else row


def clock(dsn: str) -> date:
    return one(dsn, "SELECT replay_date FROM src.replay_clock WHERE id = 1")  # type: ignore[no-any-return]


def interval(day: int) -> tuple[str, str]:
    """The DAG's data interval for day ``day`` of the schedule (01:00 Dubai daily)."""
    start = datetime.fromisoformat("2026-09-01T01:00:00+04:00") + timedelta(days=day)
    return start.isoformat(), (start + timedelta(days=1)).isoformat()


@pytest.fixture
def bank(pg_dsn: str, tmp_path: Path) -> Iterator[Bank]:
    """Fixture bank staged for replay (clock before the first day), synthetic ECB rates."""
    migrate.upgrade(pg_dsn)
    engine.init(pg_dsn, FIXTURES)
    ecb = write_synthetic_ecb(tmp_path / "ecb.csv", date(2020, 12, 1), date(2022, 12, 31))
    load_fx(p1(pg_dsn), dsn=pg_dsn, start=date(2021, 1, 1), end=date(2022, 12, 31), csv_path=ecb)
    yield Bank(pg_dsn, clock(pg_dsn))


def test_each_interval_replays_exactly_one_day(bank: Bank) -> None:
    assert berka.advance_replay(*interval(0), dsn=bank.dsn) == ReturnCode.SUCCESS
    assert clock(bank.dsn) == bank.start_clock + timedelta(days=1)
    assert berka.advance_replay(*interval(1), dsn=bank.dsn) == ReturnCode.SUCCESS
    assert clock(bank.dsn) == bank.start_clock + timedelta(days=2)
    recorded = one(bank.dsn, "SELECT count(*) FROM ctl.replay_interval WHERE status = 'done'")
    assert recorded == 2


def test_rerunning_an_interval_does_not_replay_again(bank: Bank) -> None:
    assert berka.advance_replay(*interval(0), dsn=bank.dsn) == ReturnCode.SUCCESS
    after = clock(bank.dsn)
    assert berka.advance_replay(*interval(0), dsn=bank.dsn) == ReturnCode.NO_NEW_DATA
    assert clock(bank.dsn) == after


def test_a_pending_interval_is_completed_without_a_second_day(bank: Bank) -> None:
    start, end = interval(0)
    # a run replayed the day and died before marking the interval done
    engine.advance(bank.dsn, 1)
    with psycopg.connect(bank.dsn, autocommit=True) as conn:
        conn.execute(berka.DDL)
        conn.execute(
            "INSERT INTO ctl.replay_interval (interval_start, interval_end, replay_date, status)"
            " VALUES (%s, %s, %s, 'pending')",
            (start, end, bank.start_clock + timedelta(days=1)),
        )
    assert berka.advance_replay(start, end, dsn=bank.dsn) == ReturnCode.SUCCESS
    assert clock(bank.dsn) == bank.start_clock + timedelta(days=1)
    assert (
        one(bank.dsn, "SELECT status FROM ctl.replay_interval WHERE interval_start = %s", (start,))
        == "done"
    )


def test_exhausted_replay_returns_2(bank: Bank) -> None:
    engine.advance(bank.dsn, 400)  # past the last staged day
    assert berka.advance_replay(*interval(0), dsn=bank.dsn) == ReturnCode.NO_NEW_DATA
    assert one(bank.dsn, "SELECT status FROM ctl.replay_interval") == "exhausted"


def test_engine_run_after_advance_and_rerun_changes_nothing(bank: Bank) -> None:
    engine.advance(bank.dsn, 120)  # the whole fixture bank, like a caught-up schedule
    assert berka.run_p1_engine(dsn=bank.dsn) == ReturnCode.SUCCESS
    facts = one(bank.dsn, "SELECT count(*) FROM gold.fact_transaction")
    assert facts == 11
    silver_runs = one(bank.dsn, "SELECT max(_run_id) FROM silver.transaction")
    # the same interval again: no replay, and the engine finds nothing new
    assert berka.advance_replay(*interval(0), dsn=bank.dsn) in (
        ReturnCode.SUCCESS,
        ReturnCode.NO_NEW_DATA,
    )
    code = berka.run_p1_engine(dsn=bank.dsn)
    assert code in (ReturnCode.SUCCESS, ReturnCode.NO_NEW_DATA)
    assert one(bank.dsn, "SELECT max(_run_id) FROM silver.transaction") == silver_runs
    assert one(bank.dsn, "SELECT count(*) FROM gold.fact_transaction") == facts
