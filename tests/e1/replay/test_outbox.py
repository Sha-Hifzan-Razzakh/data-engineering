"""Outbox events written by the replay in the same transaction as the change."""

import json
from datetime import date
from pathlib import Path
from typing import Any

import psycopg
import pytest

from e1.replay import engine
from streaming import register_schemas

pytestmark = pytest.mark.db


def _rows(dsn: str, query: str) -> list[tuple[Any, ...]]:
    with psycopg.connect(dsn) as conn:
        return conn.execute(query).fetchall()


def _events(dsn: str, event_type: str) -> list[dict[str, Any]]:
    rows = _rows(
        dsn,
        f"SELECT payload FROM src.outbox WHERE event_type = '{event_type}' ORDER BY created_at",
    )
    return [r[0] for r in rows]


def test_exactly_one_transaction_posted_per_transaction(bank_dsn: str, fixtures_dir: Path) -> None:
    engine.init(bank_dsn, fixtures_dir)
    engine.advance(bank_dsn, 2000)
    posted = _events(bank_dsn, "TransactionPosted")
    trans_ids = [r[0] for r in _rows(bank_dsn, "SELECT trans_id FROM src.transaction")]
    assert sorted(e["trans_id"] for e in posted) == sorted(trans_ids)
    first = next(e for e in posted if e["trans_id"] == min(trans_ids))
    row = _rows(
        bank_dsn,
        f"SELECT account_id, trans_date::text, type, amount::text, balance::text"
        f" FROM src.transaction WHERE trans_id = {first['trans_id']}",
    )[0]
    assert (first["account_id"], first["trans_date"], first["type"]) == row[:3]
    assert (first["amount"], first["balance_after"]) == row[3:]
    assert first["replay_date"] == first["trans_date"]


def test_account_opened_once_per_account_with_owner(bank_dsn: str, fixtures_dir: Path) -> None:
    engine.init(bank_dsn, fixtures_dir)
    engine.advance(bank_dsn, 2000)
    opened = _events(bank_dsn, "AccountOpened")
    accounts = _rows(
        bank_dsn,
        "SELECT a.account_id, d.client_id FROM src.account a"
        " JOIN src.disposition d ON d.account_id = a.account_id AND d.type = 'OWNER'",
    )
    assert sorted((e["account_id"], e["owner_client_id"]) for e in opened) == sorted(accounts)


def test_loan_status_changed_at_maturity(bank_dsn: str, fixtures_dir: Path) -> None:
    engine.init(bank_dsn, fixtures_dir)
    engine.advance(bank_dsn, (date(2022, 1, 9) - date(2020, 12, 31)).days)
    assert _events(bank_dsn, "LoanStatusChanged") == []
    engine.advance(bank_dsn, 1)
    changed = _events(bank_dsn, "LoanStatusChanged")
    assert [(e["loan_id"], e["old_status"], e["new_status"]) for e in changed] == [(5314, "C", "A")]
    assert changed[0]["replay_date"] == "2022-01-10"


def test_events_and_changes_commit_together(
    bank_dsn: str, fixtures_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    engine.init(bank_dsn, fixtures_dir)
    # Fail on day 3 AFTER the outbox inserts, just before the clock moves.
    fail_on_day_3 = "SELECT CASE WHEN %(day)s::date = '2021-01-03' THEN 1 / 0 ELSE 1 END"
    failing = [*engine.DAY_STATEMENTS[:-1], fail_on_day_3, engine.DAY_STATEMENTS[-1]]
    monkeypatch.setattr(engine, "DAY_STATEMENTS", failing)
    with pytest.raises(psycopg.errors.DivisionByZero):
        engine.advance(bank_dsn, 3)
    day3 = _rows(
        bank_dsn,
        "SELECT (SELECT count(*) FROM src.transaction WHERE trans_date = '2021-01-03'),"
        " (SELECT count(*) FROM src.outbox WHERE payload->>'replay_date' = '2021-01-03')",
    )[0]
    assert day3 == (0, 0)
    counts = _rows(
        bank_dsn,
        "SELECT (SELECT count(*) FROM src.transaction),"
        " (SELECT count(*) FROM src.outbox WHERE event_type = 'TransactionPosted')",
    )[0]
    assert counts[0] == counts[1] > 0


def test_outbox_rows_route_to_the_account_topic(bank_dsn: str, fixtures_dir: Path) -> None:
    engine.init(bank_dsn, fixtures_dir)
    engine.advance(bank_dsn, 5)
    rows = _rows(
        bank_dsn,
        "SELECT DISTINCT aggregate_type, event_version FROM src.outbox",
    )
    assert rows == [("account", 1)]
    mismatched = _rows(
        bank_dsn,
        "SELECT count(*) FROM src.outbox WHERE aggregate_id <> payload->>'account_id'",
    )
    assert mismatched == [(0,)]


def test_payloads_validate_against_the_avro_contracts(bank_dsn: str, fixtures_dir: Path) -> None:
    fastavro = pytest.importorskip("fastavro")
    from fastavro.validation import validate

    engine.init(bank_dsn, fixtures_dir)
    engine.advance(bank_dsn, 2000)
    contracts = {
        e.event_type: fastavro.parse_schema(e.schema) for e in register_schemas.load_schemas()
    }
    rows = _rows(bank_dsn, "SELECT event_type, payload FROM src.outbox")
    assert {r[0] for r in rows} == set(contracts)
    for event_type, payload in rows:
        # round-trip through JSON text, as the router's expanded payload would
        assert validate(json.loads(json.dumps(payload)), contracts[event_type], raise_errors=True)


def test_prune_outbox_uses_the_replay_clock(bank_dsn: str, fixtures_dir: Path) -> None:
    engine.init(bank_dsn, fixtures_dir)
    engine.advance(bank_dsn, 2000)
    total = _rows(bank_dsn, "SELECT count(*) FROM src.outbox")[0][0]
    assert engine.prune_outbox(bank_dsn, 100_000) == 0
    deleted = engine.prune_outbox(bank_dsn, 7)
    remaining = _rows(bank_dsn, "SELECT count(*) FROM src.outbox")[0][0]
    assert deleted > 0 and deleted + remaining == total
    oldest = _rows(
        bank_dsn,
        "SELECT min((payload->>'replay_date')::date)"
        " >= (SELECT replay_date - 7 FROM src.replay_clock) FROM src.outbox",
    )[0][0]
    assert oldest is True


def test_replica_identity_full_on_captured_tables(bank_dsn: str) -> None:
    rows = _rows(
        bank_dsn,
        "SELECT c.relname, c.relreplident FROM pg_class c"
        " JOIN pg_namespace n ON n.oid = c.relnamespace"
        " WHERE n.nspname = 'src' AND c.relname IN ('transaction', 'account', 'loan')"
        " ORDER BY 1",
    )
    assert rows == [("account", "f"), ("loan", "f"), ("transaction", "f")]
