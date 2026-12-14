from datetime import date
from pathlib import Path

import psycopg
import pytest

from e1.replay import engine

pytestmark = pytest.mark.db


def _one(dsn: str, query: str) -> object:
    with psycopg.connect(dsn) as conn:
        row = conn.execute(query).fetchone()
    assert row is not None
    return row[0]


def test_init_stages_everything_and_sets_clock(bank_dsn: str, fixtures_dir: Path) -> None:
    counts = engine.init(bank_dsn, fixtures_dir)
    assert counts["transaction"] == 11
    assert _one(bank_dsn, "SELECT count(*) FROM src.district") == 2
    assert _one(bank_dsn, "SELECT count(*) FROM src.account") == 0
    assert _one(bank_dsn, "SELECT replay_date FROM src.replay_clock") == date(2020, 12, 31)
    # client 4 is an authorised user on account 1, so appears with it
    assert _one(bank_dsn, "SELECT first_date FROM replay.client WHERE client_id = 4") == date(
        2021, 1, 1
    )


def test_init_twice_needs_reset(bank_dsn: str, fixtures_dir: Path) -> None:
    engine.init(bank_dsn, fixtures_dir)
    with pytest.raises(engine.ReplayError, match="already initialised"):
        engine.init(bank_dsn, fixtures_dir)
    engine.advance(bank_dsn, 3)
    engine.init(bank_dsn, fixtures_dir, reset=True)
    assert _one(bank_dsn, "SELECT count(*) FROM src.transaction") == 0


def test_missing_files_are_reported(bank_dsn: str, tmp_path: Path) -> None:
    with pytest.raises(engine.ReplayError, match=r"trans\.asc"):
        engine.init(bank_dsn, tmp_path)


def test_advance_one_day_loads_that_day_only(bank_dsn: str, fixtures_dir: Path) -> None:
    engine.init(bank_dsn, fixtures_dir)
    assert engine.advance(bank_dsn, 1) == [date(2021, 1, 1)]
    assert _one(bank_dsn, "SELECT count(*) FROM src.account") == 1
    assert _one(bank_dsn, "SELECT count(*) FROM src.client") == 2  # owner and authorised user
    assert _one(bank_dsn, "SELECT count(*) FROM src.disposition") == 2
    assert _one(bank_dsn, "SELECT count(*) FROM src.standing_order") == 1
    assert _one(bank_dsn, "SELECT count(*) FROM src.transaction") == 1
    assert _one(bank_dsn, "SELECT current_balance FROM src.account WHERE account_id = 1") == 1000


def test_one_replay_day_is_one_transaction(
    bank_dsn: str, fixtures_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    engine.init(bank_dsn, fixtures_dir)
    # Fail on the third day only, after that day's transactions were inserted.
    fail_on_day_3 = "SELECT CASE WHEN %(day)s::date = '2021-01-03' THEN 1 / 0 ELSE 1 END"
    failing = [*engine.DAY_STATEMENTS[:5], fail_on_day_3, *engine.DAY_STATEMENTS[5:]]
    monkeypatch.setattr(engine, "DAY_STATEMENTS", failing)
    with pytest.raises(psycopg.errors.DivisionByZero):
        engine.advance(bank_dsn, 3)
    # Days 1 and 2 committed on their own; day 3 left nothing behind.
    assert _one(bank_dsn, "SELECT replay_date FROM src.replay_clock") == date(2021, 1, 2)
    assert _one(bank_dsn, "SELECT count(*) FROM src.transaction") == 2
    assert (
        _one(bank_dsn, "SELECT count(*) FROM src.transaction WHERE trans_date = '2021-01-03'") == 0
    )
    monkeypatch.undo()
    assert engine.advance(bank_dsn, 1) == [date(2021, 1, 3)]
    assert (
        _one(bank_dsn, "SELECT count(*) FROM src.transaction WHERE trans_date = '2021-01-03'") == 2
    )


def test_balance_is_the_days_last_transaction(bank_dsn: str, fixtures_dir: Path) -> None:
    engine.init(bank_dsn, fixtures_dir)
    engine.advance(bank_dsn, 3)
    # two withdrawals on 2021-01-03: the later one (higher trans_id) leaves 750
    assert _one(bank_dsn, "SELECT current_balance FROM src.account WHERE account_id = 1") == 750


def test_balances_match_last_transaction_after_full_replay(
    bank_dsn: str, fixtures_dir: Path
) -> None:
    engine.init(bank_dsn, fixtures_dir)
    engine.advance(bank_dsn, 2000)
    mismatches = _one(
        bank_dsn,
        """SELECT count(*) FROM src.account a
           JOIN LATERAL (SELECT balance FROM src.transaction t WHERE t.account_id = a.account_id
                         ORDER BY trans_date DESC, trans_id DESC LIMIT 1) last ON true
           WHERE a.current_balance <> last.balance""",
    )
    assert mismatches == 0
    assert _one(bank_dsn, "SELECT count(*) FROM src.transaction") == 11
    assert _one(bank_dsn, "SELECT count(*) FROM src.card") == 1


def test_finished_loan_flips_at_maturity(bank_dsn: str, fixtures_dir: Path) -> None:
    engine.init(bank_dsn, fixtures_dir)
    days = engine.advance(bank_dsn, 2000)
    assert days[-1] == date(2022, 1, 10)  # last staged day is the finished loan's maturity
    # replay again to just before maturity and check the running status
    engine.init(bank_dsn, fixtures_dir, reset=True)
    engine.advance(bank_dsn, (date(2022, 1, 9) - date(2020, 12, 31)).days)
    query = "SELECT status FROM src.loan WHERE loan_id = 5314"
    assert _one(bank_dsn, query) == "C"  # recorded A, inserted as running
    with psycopg.connect(bank_dsn) as conn:
        before = conn.execute("SELECT updated_at FROM src.loan WHERE loan_id = 5314").fetchone()
    engine.advance(bank_dsn, 1)
    assert _one(bank_dsn, query) == "A"
    with psycopg.connect(bank_dsn) as conn:
        after = conn.execute("SELECT updated_at FROM src.loan WHERE loan_id = 5314").fetchone()
    assert before is not None and after is not None and after[0] > before[0]
    assert _one(bank_dsn, "SELECT status FROM src.loan WHERE loan_id = 5316") == "C"


def test_advance_stops_at_last_staged_day(bank_dsn: str, fixtures_dir: Path) -> None:
    engine.init(bank_dsn, fixtures_dir)
    engine.advance(bank_dsn, 2000)
    assert engine.advance(bank_dsn, 5) == []
    current = engine.status(bank_dsn)
    assert current.days_remaining == 0
    assert current.src_transactions == current.staged_transactions == 11


def test_advance_before_init_is_refused(bank_dsn: str) -> None:
    with pytest.raises(engine.ReplayError, match="not initialised"):
        engine.advance(bank_dsn, 1)


def test_dates_are_shifted_by_28_years_and_keep_weekdays(bank_dsn: str, fixtures_dir: Path) -> None:
    engine.init(bank_dsn, fixtures_dir)
    engine.advance(bank_dsn, 40)
    shifted = _one(bank_dsn, "SELECT trans_date FROM src.transaction WHERE trans_id = 108")
    assert shifted == date(2021, 1, 31)
    assert isinstance(shifted, date) and shifted.weekday() == date(1993, 1, 31).weekday()
