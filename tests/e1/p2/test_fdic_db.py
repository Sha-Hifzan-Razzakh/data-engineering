"""FDIC end to end on Postgres, offline: institutions, quarterly financials, history, gold."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import date
from decimal import Decimal
from typing import Any

import psycopg
import pytest

from de_core.errors import ReturnCode
from de_core.state.migrate import upgrade
from e1.p2 import fdic
from tests.e1.p2.fdic_replay import FdicReplay, fixture

pytestmark = pytest.mark.db


@pytest.fixture
def dsn(pg_dsn: str) -> str:
    upgrade(pg_dsn)
    return pg_dsn


@pytest.fixture
def conn(dsn: str) -> Iterator[psycopg.Connection]:
    with psycopg.connect(dsn, autocommit=True) as c:
        yield c


def _rows(conn: psycopg.Connection, query: str) -> list[dict[str, Any]]:
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        return cur.execute(query).fetchall()


def _financial_runs(conn: psycopg.Connection) -> int:
    row = conn.execute(
        "SELECT count(*) FROM ctl.run WHERE pipeline_id = 'e1_p2_fdic' "
        "AND params ->> 'entity' = 'financials'"
    ).fetchone()
    assert row is not None
    return int(row[0])


def test_institutions_full_refresh(dsn: str, conn: psycopg.Connection) -> None:
    replay = FdicReplay()
    assert fdic.refresh("institutions", dsn=dsn, transport=replay.transport) == ReturnCode.SUCCESS
    banks = {r["cert"]: r for r in _rows(conn, "SELECT * FROM silver.bank_institution")}
    assert sorted(banks) == [1001, 1002, 1003]
    gulf = banks[1001]
    assert gulf["name"] == "Gulf Trust Bank" and gulf["state_code"] == "TX"
    assert gulf["is_active"] is True and banks[1002]["is_active"] is False
    assert gulf["established_date"] == date(1990, 1, 15)  # MM/DD/YYYY
    assert banks[1002]["established_date"] == date(1975, 6, 2)  # ISO
    assert gulf["office_count"] == 12 and banks[1002]["website"] is None
    sent = replay.requests[0].url.params
    assert sent["fields"].startswith("CERT,NAME") and sent["sort_by"] == "CERT"
    assert sent["limit"] == "10000" and sent["offset"] == "0"

    first_run = gulf["_run_id"]
    assert fdic.refresh("institutions", dsn=dsn, transport=FdicReplay().transport) == 0
    again = {r["cert"]: r for r in _rows(conn, "SELECT * FROM silver.bank_institution")}
    assert again[1001]["_run_id"] == first_run  # unchanged rows are not rewritten


def test_financials_scaled_and_each_quarter_loads_once(dsn: str, conn: psycopg.Connection) -> None:
    replay = FdicReplay()
    code = fdic.load_financials(
        quarter="2024-03-31", dsn=dsn, transport=replay.transport, today="2024-08-01"
    )
    assert code == ReturnCode.SUCCESS
    assert replay.filters_sent("financials") == ["REPDTE:20240331"]
    q1 = {r["cert"]: r for r in _rows(conn, "SELECT * FROM silver.bank_financials")}
    assert sorted(q1) == [1001, 1002, 1003]
    assert q1[1001]["asset_usd"] == Decimal(500_000_000)  # x 1,000
    assert q1[1001]["deposits_usd"] == Decimal(410_000_000)
    assert q1[1002]["net_income_usd"] == Decimal(-300_000)
    assert q1[1001]["quarter_end"] == date(2024, 3, 31)

    # Catch-up: the next quarter after the newest in silver, then stop at today's limit.
    replay = FdicReplay()
    assert fdic.load_financials(dsn=dsn, transport=replay.transport, today="2024-08-01") == 0
    assert replay.filters_sent("financials") == ["REPDTE:20240630"]
    assert _financial_runs(conn) == 2

    # Nothing newer has ended: no request, no run, code 2.
    replay = FdicReplay()
    assert fdic.load_financials(dsn=dsn, transport=replay.transport, today="2024-08-01") == 2
    assert replay.requests == [] and _financial_runs(conn) == 2

    # The quarter has ended but FDIC hasn't published it yet: one empty run, code 2.
    replay = FdicReplay()
    assert fdic.load_financials(dsn=dsn, transport=replay.transport, today="2024-12-01") == 2
    assert replay.filters_sent("financials") == ["REPDTE:20240930"]
    count = conn.execute("SELECT count(*) FROM silver.bank_financials").fetchone()
    assert count == (5,)


def test_catch_up_from_empty_loads_every_published_quarter(
    dsn: str, conn: psycopg.Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(fdic, "FINANCIALS_START", date(2024, 3, 31))
    replay = FdicReplay()
    assert fdic.load_financials(dsn=dsn, transport=replay.transport, today="2025-01-15") == 0
    # 2024Q1 and Q2 load; Q3 is empty, so catch-up stops there (Q4 is never requested).
    assert replay.filters_sent("financials") == [
        "REPDTE:20240331",
        "REPDTE:20240630",
        "REPDTE:20240930",
    ]
    assert _financial_runs(conn) == 3


def test_f01_quarantines_a_non_quarter_end(dsn: str, conn: psycopg.Connection) -> None:
    rows = [*fixture("financials")[:3], {"CERT": 1004, "REPDTE": "20240330", "ASSET": 10}]
    replay = FdicReplay(financials=rows, ignore_filters=True)
    code = fdic.load_financials(quarter="2024-03-31", dsn=dsn, transport=replay.transport)
    assert code == ReturnCode.QUALITY_THRESHOLD_BREACHED  # 1 of 4 rows is above 1%
    quarantined = _rows(conn, "SELECT cert, rule_id FROM quarantine.bank_financials")
    assert quarantined == [{"cert": 1004, "rule_id": "F01"}]


def test_history_merger_lands_with_acquirer_and_successor(
    dsn: str, conn: psycopg.Connection
) -> None:
    replay = FdicReplay()
    assert fdic.refresh("history", dsn=dsn, transport=replay.transport) == ReturnCode.SUCCESS
    assert replay.filters_sent("history") == ["PROCDATE:[2010-01-01 TO *]"]
    events = {r["cert"]: r for r in _rows(conn, "SELECT * FROM silver.bank_history")}
    assert sorted(events) == [1002, 1003, 1005]  # the 2009 event is before the window
    merger = events[1002]
    assert merger["is_merger"] is True and merger["change_code"] == "223"
    assert merger["acquirer_cert"] == 1001 and merger["outgoing_cert"] == 1002
    assert merger["surviving_cert"] == 1001
    assert merger["effective_date"] == date(2024, 6, 15)
    assert merger["processed_date"] == date(2024, 6, 20)
    assert len(merger["event_id"]) == 64
    pcert_only = events[1005]  # no ACQ_/SUR_ fields: PCERT fills both
    assert pcert_only["acquirer_cert"] == 1003 and pcert_only["surviving_cert"] == 1003
    assert pcert_only["outgoing_cert"] is None
    assert events[1003]["is_merger"] is False and events[1003]["acquirer_cert"] is None

    # Next run re-reads from the newest processed date minus 7 days; nothing changes.
    replay = FdicReplay()
    assert fdic.refresh("history", dsn=dsn, transport=replay.transport) == 0
    assert replay.filters_sent("history") == ["PROCDATE:[2024-06-13 TO *]"]
    count = conn.execute("SELECT count(*) FROM silver.bank_history").fetchone()
    assert count == (3,)


def test_gold_bank_quarter_in_aed(dsn: str, conn: psycopg.Connection) -> None:
    assert fdic.refresh("institutions", dsn=dsn, transport=FdicReplay().transport) == 0
    # Load Q2 first, then backfill Q1: Q2's quarter-on-quarter change must be refreshed.
    for q in ("2024-06-30", "2024-03-31"):
        if q == "2024-03-31":
            assert fdic.build_gold(dsn=dsn) == ReturnCode.SUCCESS
            before = _rows(
                conn,
                "SELECT assets_qoq_change_pct FROM gold.bank_quarter "
                "WHERE cert = 1001 AND quarter_end_date_sk = 20240630",
            )
            assert before == [{"assets_qoq_change_pct": None}]
        assert fdic.load_financials(quarter=q, dsn=dsn, transport=FdicReplay().transport) == 0
    assert fdic.build_gold(dsn=dsn) == ReturnCode.SUCCESS
    gold = {
        (r["cert"], r["quarter"]): r
        for r in _rows(conn, "SELECT * FROM gold.bank_quarter ORDER BY cert, quarter")
    }
    assert sorted(gold) == [
        (1001, "2024Q1"),
        (1001, "2024Q2"),
        (1002, "2024Q1"),
        (1003, "2024Q1"),
        (1003, "2024Q2"),
    ]
    q2 = gold[(1001, "2024Q2")]
    assert q2["bank_name"] == "Gulf Trust Bank" and q2["counterparty_sk"] == -1
    assert q2["quarter_end_date_sk"] == 20240630
    assert q2["assets_usd"] == Decimal(550_000_000)
    assert q2["assets_aed"] == Decimal(2_019_875_000)  # 550,000,000 x 3.6725
    assert q2["deposits_to_assets"] == Decimal("0.8000")
    assert q2["assets_qoq_change_pct"] == Decimal("10.00")  # refreshed after the backfill
    assert gold[(1002, "2024Q1")]["net_income_aed"] == Decimal(-1_101_750)
    zero = gold[(1003, "2024Q1")]
    assert zero["deposits_to_assets"] is None  # assets are zero
    assert gold[(1003, "2024Q2")]["assets_qoq_change_pct"] is None  # previous assets zero

    assert fdic.build_gold(dsn=dsn) == ReturnCode.NO_NEW_DATA
