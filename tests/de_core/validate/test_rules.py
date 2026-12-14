"""Every P1 rule (T01-R01, plus the domain-code rules) with a passing and a failing fixture."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from typing import Any

import psycopg
import pytest

from de_core.errors import QualityThresholdError, ReturnCode
from de_core.validate import validate_stage
from tests.de_core.validate.helpers import TRANSACTION_DDL, count, entity, make_stage, rules

pytestmark = pytest.mark.db

STAGE = "stage.transaction__src"
T0 = datetime(2026, 1, 1, tzinfo=UTC)
DISTRICT_DDL = "district_id integer, unemp_rate_95 text, crimes_95 text"
CLIENT_DDL = "client_id integer, birth_number char(6), district_id integer"


@pytest.fixture
def conn(pg_dsn: str) -> Iterator[psycopg.Connection[Any]]:
    with psycopg.connect(pg_dsn, autocommit=True) as c:
        c.execute("CREATE SCHEMA src")
        c.execute("CREATE TABLE src.replay_clock (id smallint PRIMARY KEY, replay_date date)")
        c.execute("INSERT INTO src.replay_clock VALUES (1, '2026-01-31')")
        yield c


def tx(
    trans_id: int,
    *,
    account_id: int = 1,
    day: date = date(2026, 1, 10),
    type_: str = "PRIJEM",
    amount: float = 100.0,
    balance: float = 100.0,
    k_symbol: str | None = "UROK",
    updated: datetime = T0,
) -> tuple[Any, ...]:
    return (trans_id, account_id, day, type_, None, amount, balance, k_symbol, None, None, updated)


def run(conn: psycopg.Connection[Any], ent: str, stage: str, *ids: str):  # type: ignore[no-untyped-def]
    return validate_stage(conn, run_id=1, entity=entity(ent), rules=rules(ent, *ids), stage=stage)


def test_t01_duplicate_trans_id_keeps_latest(conn: psycopg.Connection[Any]) -> None:
    make_stage(
        conn,
        STAGE,
        TRANSACTION_DDL,
        [
            tx(1, amount=10, updated=T0),
            tx(1, amount=20, updated=T0 + timedelta(minutes=5)),
            tx(2),
        ],
    )
    res = run(conn, "transaction", STAGE, "T01")
    assert res.rows_deduplicated == 1 and res.rows_out == 2
    assert count(conn, "SELECT amount FROM stage.transaction__src WHERE trans_id = 1") == 20


def test_t01_passes_unique_batch(conn: psycopg.Connection[Any]) -> None:
    make_stage(conn, STAGE, TRANSACTION_DDL, [tx(1), tx(2)])
    assert run(conn, "transaction", STAGE, "T01").rows_deduplicated == 0


def test_t02_negative_amount_is_quarantined(conn: psycopg.Connection[Any]) -> None:
    make_stage(conn, STAGE, TRANSACTION_DDL, [tx(1, amount=-5), tx(2, amount=0), tx(3)])
    res = run(conn, "transaction", STAGE, "T02")
    assert (res.rows_quarantined, res.rows_out) == (1, 2)
    row = conn.execute(
        "SELECT trans_id, rule_id, reason, status FROM quarantine.transaction"
    ).fetchone()
    assert row == (1, "e1_p1_core_banking.T02", "NEGATIVE_AMOUNT", "open")


def test_t03_unknown_type_is_quarantined(conn: psycopg.Connection[Any]) -> None:
    make_stage(
        conn,
        STAGE,
        TRANSACTION_DDL,
        [
            tx(1, type_="XXX"),
            tx(2, type_="PRIJEM"),
            tx(3, type_="VYDAJ"),
            tx(4, type_="VYBER"),
        ],
    )
    res = run(conn, "transaction", STAGE, "T03")
    assert res.rows_quarantined == 1
    assert conn.execute("SELECT reason FROM quarantine.transaction").fetchone() == ("UNKNOWN_TYPE",)


def test_t04_orphan_account_is_counted_not_removed(conn: psycopg.Connection[Any]) -> None:
    make_stage(conn, "stage.account__src", "account_id integer", [(1,)])
    make_stage(conn, STAGE, TRANSACTION_DDL, [tx(1, account_id=1), tx(2, account_id=99)])
    res = validate_stage(
        conn,
        run_id=1,
        entity=entity("transaction"),
        rules=rules("transaction", "T04"),
        stage=STAGE,
        stage_of={"account": "stage.account__src"},
    )
    t04 = res.by_rule()["e1_p1_core_banking.T04"]
    assert (t04.action, t04.rows, t04.status) == ("warn", 1, "succeeded")
    assert res.rows_out == 2 and res.rows_quarantined == 0


def test_t04_uses_silver_account_once_it_exists(conn: psycopg.Connection[Any]) -> None:
    conn.execute("CREATE SCHEMA silver")
    conn.execute("CREATE TABLE silver.account (account_id bigint PRIMARY KEY)")
    conn.execute("INSERT INTO silver.account VALUES (1), (99)")
    make_stage(conn, STAGE, TRANSACTION_DDL, [tx(1, account_id=1), tx(2, account_id=99)])
    res = run(conn, "transaction", STAGE, "T04")
    assert res.by_rule()["e1_p1_core_banking.T04"].rows == 0


def test_t05_future_date_is_quarantined(conn: psycopg.Connection[Any]) -> None:
    make_stage(
        conn,
        STAGE,
        TRANSACTION_DDL,
        [
            tx(1, day=date(2026, 1, 31)),
            tx(2, day=date(2026, 2, 1)),
        ],
    )
    res = run(conn, "transaction", STAGE, "T05")
    assert res.rows_quarantined == 1
    assert conn.execute("SELECT trans_id, reason FROM quarantine.transaction").fetchone() == (
        2,
        "FUTURE_DATE",
    )


def test_t06_balance_break_is_a_warning(conn: psycopg.Connection[Any]) -> None:
    make_stage(
        conn,
        STAGE,
        TRANSACTION_DDL,
        [
            tx(1, day=date(2026, 1, 1), amount=100, balance=100),
            tx(2, day=date(2026, 1, 2), type_="VYDAJ", amount=30, balance=70),  # continuous
            tx(3, day=date(2026, 1, 3), amount=10, balance=500),  # break
        ],
    )
    res = run(conn, "transaction", STAGE, "T06")
    assert res.by_rule()["e1_p1_core_banking.T06"].rows == 1
    assert res.rows_out == 3


def test_t07_blank_k_symbol_becomes_null(conn: psycopg.Connection[Any]) -> None:
    make_stage(
        conn,
        STAGE,
        TRANSACTION_DDL,
        [
            tx(1, k_symbol=" "),
            tx(2, k_symbol=""),
            tx(3, k_symbol="UROK"),
            tx(4, k_symbol=None),
        ],
    )
    res = run(conn, "transaction", STAGE, "T07")
    assert res.rows_fixed == 2
    assert count(conn, "SELECT count(*) FROM stage.transaction__src WHERE k_symbol IS NULL") == 3


def test_d01_question_marks_are_flagged(conn: psycopg.Connection[Any]) -> None:
    make_stage(
        conn,
        "stage.district__src",
        DISTRICT_DDL,
        [
            (1, "0.29", "85677"),
            (69, "?", "?"),
            (70, "1.5", "?"),
        ],
    )
    res = run(conn, "district", "stage.district__src", "D01a", "D01b")
    by = res.by_rule()
    assert by["e1_p1_core_banking.D01a"].rows == 1
    assert by["e1_p1_core_banking.D01b"].rows == 2
    assert res.rows_out == 3 and res.rows_fixed == 3
    rows = conn.execute(
        "SELECT district_id, unemp_rate_95, unemp_rate_95_missing, crimes_95, crimes_95_missing"
        " FROM stage.district__src ORDER BY district_id"
    ).fetchall()
    assert rows == [
        (1, "0.29", False, "85677", False),
        (69, None, True, None, True),
        (70, "1.5", False, None, True),
    ]


def test_d01_passes_clean_districts(conn: psycopg.Connection[Any]) -> None:
    make_stage(conn, "stage.district__src", DISTRICT_DDL, [(1, "0.29", "85677")])
    res = run(conn, "district", "stage.district__src", "D01a", "D01b")
    assert sum(r.rows for r in res.rules) == 0


@pytest.mark.parametrize(
    ("birth_number", "ok"),
    [
        ("706213", True),  # woman, 13 Dec 1970
        ("450204", True),  # man, 4 Feb 1945
        ("960229", True),  # leap day 1996
        ("950229", False),  # no 29 Feb in 1995
        ("701332", False),  # month 13
        ("706313", False),  # month 63
        ("70A213", False),  # not digits
        ("700100", False),  # day 0
    ],
)
def test_c01_birth_number(conn: psycopg.Connection[Any], birth_number: str, ok: bool) -> None:
    make_stage(conn, "stage.client__src", CLIENT_DDL, [(1, birth_number, 1)])
    res = run(conn, "client", "stage.client__src", "C01")
    assert res.rows_quarantined == (0 if ok else 1)
    if not ok:
        assert conn.execute("SELECT reason FROM quarantine.client").fetchone() == (
            "BAD_BIRTH_NUMBER",
        )


def test_r01_threshold_breach_returns_3(conn: psycopg.Connection[Any]) -> None:
    rows = [tx(i) for i in range(1, 50)] + [tx(50, amount=-1)]  # 1 of 50 = 2%
    make_stage(conn, STAGE, TRANSACTION_DDL, rows)
    res = run(conn, "transaction", STAGE, "T02", "R01")
    assert res.quarantine_share == pytest.approx(0.02)
    assert res.return_code is ReturnCode.QUALITY_THRESHOLD_BREACHED
    r01 = res.by_rule()["e1_p1_core_banking.R01"]
    assert r01.breached and r01.value == pytest.approx(0.02)
    with pytest.raises(QualityThresholdError):
        res.raise_on_breach()


def test_r01_within_threshold_returns_1(conn: psycopg.Connection[Any]) -> None:
    rows = [tx(i) for i in range(1, 200)] + [tx(200, amount=-1)]  # 0.5%
    make_stage(conn, STAGE, TRANSACTION_DDL, rows)
    res = run(conn, "transaction", STAGE, "T02", "R01")
    assert res.return_code is ReturnCode.SUCCESS_WITH_QUARANTINE
    clean = make_stage(conn, STAGE, TRANSACTION_DDL, [tx(1)])
    assert run(conn, "transaction", clean, "T02", "R01").return_code is ReturnCode.SUCCESS


def test_empty_batch_is_no_new_data(conn: psycopg.Connection[Any]) -> None:
    make_stage(conn, STAGE, TRANSACTION_DDL, [])
    assert run(conn, "transaction", STAGE, "T02").return_code is ReturnCode.NO_NEW_DATA


@pytest.mark.parametrize(
    ("ent", "rule", "ddl", "good", "bad"),
    [
        (
            "account",
            "A01",
            "account_id integer, frequency text",
            (1, "POPLATEK MESICNE"),
            (2, "WEEKLY"),
        ),
        ("disposition", "P01", "disp_id integer, type text", (1, "OWNER"), (2, "USER")),
        ("loan", "L01", "loan_id integer, status text", (1, "A"), (2, "E")),
        ("loan", "L02", "loan_id integer, duration smallint", (1, 24), (2, 18)),
        (
            "loan",
            "L03",
            "loan_id integer, amount numeric, payments numeric",
            (1, 1000, 50),
            (2, 1000, 0),
        ),
        ("card", "K01", "card_id integer, type text", (1, "gold"), (2, "platinum")),
        ("standing_order", "O01", "order_id integer, amount numeric", (1, 10), (2, 0)),
    ],
)
def test_domain_code_rules(
    conn: psycopg.Connection[Any],
    ent: str,
    rule: str,
    ddl: str,
    good: tuple[Any, ...],
    bad: tuple[Any, ...],
) -> None:
    stage = make_stage(conn, f"stage.{ent}__src", ddl, [good, bad])
    res = run(conn, ent, stage, rule)
    assert (res.rows_quarantined, res.rows_out) == (1, 1)


def test_failing_row_is_tagged_with_every_rule_it_broke(conn: psycopg.Connection[Any]) -> None:
    make_stage(conn, STAGE, TRANSACTION_DDL, [tx(1, amount=-1, type_="XXX")])
    run(conn, "transaction", STAGE, "T02", "T03")
    row = conn.execute("SELECT rule_id, failed_rules FROM quarantine.transaction").fetchone()
    assert row == (
        "e1_p1_core_banking.T02",
        ["e1_p1_core_banking.T02", "e1_p1_core_banking.T03"],
    )
