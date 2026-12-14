"""Full Berka dataset checks. Run with ``BERKA_DATA_DIR=... pytest --run-slow``."""

import os
from pathlib import Path

import psycopg
import pytest

from e1.replay import engine

pytestmark = [pytest.mark.db, pytest.mark.slow]

DATA_DIR = os.environ.get("BERKA_DATA_DIR")


@pytest.mark.skipif(not DATA_DIR, reason="set BERKA_DATA_DIR to the folder with the .asc files")
def test_full_replay_loads_1056320_transactions(bank_dsn: str) -> None:
    assert DATA_DIR is not None
    counts = engine.init(bank_dsn, Path(DATA_DIR))
    assert counts == {
        "district": 77,
        "account": 4500,
        "client": 5369,
        "disposition": 5369,
        "standing_order": 6471,
        "transaction": 1_056_320,
        "loan": 682,
        "card": 892,
    }
    days = engine.advance(bank_dsn, 3000)
    assert days[0].isoformat() == "2021-01-01"
    with psycopg.connect(bank_dsn) as conn:
        row = conn.execute(
            "SELECT (SELECT count(*) FROM src.transaction),"
            " (SELECT count(*) FROM src.loan WHERE status IN ('A', 'B')),"
            " (SELECT count(*) FROM src.account a JOIN LATERAL ("
            "   SELECT balance FROM src.transaction t WHERE t.account_id = a.account_id"
            "   ORDER BY trans_date DESC, trans_id DESC LIMIT 1) l ON true"
            "  WHERE a.current_balance <> l.balance)"
        ).fetchone()
    assert row == (1_056_320, 234, 0)
    with psycopg.connect(bank_dsn) as conn:
        events = dict(
            conn.execute(
                "SELECT event_type, count(*) FROM src.outbox GROUP BY event_type"
            ).fetchall()
        )
    # one event per transaction and per account opened; one per loan finished at maturity
    assert events == {
        "TransactionPosted": 1_056_320,
        "AccountOpened": 4500,
        "LoanStatusChanged": 234,
    }
