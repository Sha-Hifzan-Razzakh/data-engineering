"""Seeded gold tables for the serving tests, created from the single-source catalog."""

from __future__ import annotations

import datetime as dt
from collections.abc import Iterator
from dataclasses import dataclass

import psycopg
import pytest

from e1.catalog.columns import table
from e1.catalog.model import Table
from e1.serving.segments import postgres_ddl

SALT = "ab" * 16
GOLD_TABLES = (
    "gold.dim_district",
    "gold.dim_client",
    "gold.dim_account",
    "gold.fact_transaction",
    "gold.fact_account_balance_daily",
    "gold.fact_loan",
    "gold.agg_account_month",
)
MONTH = dt.date(2024, 1, 1)


def table_ddl(t: Table) -> str:
    defaults = {"_run_id": " DEFAULT 0", "_updated_at": " DEFAULT now()"}
    cols = ",\n  ".join(
        f'"{c.name}" {c.type}{"" if c.nullable else " NOT NULL"}{defaults.get(c.name, "")}'
        for c in t.columns
    )
    pk = ", ".join(f'"{k}"' for k in t.primary_key)
    return f"CREATE TABLE {t.fqn} (\n  {cols},\n  PRIMARY KEY ({pk})\n)"


@dataclass(frozen=True)
class Cell:
    region_sk: int
    count: int
    birth: dt.date
    gender: str
    card: str | None
    balance: int
    loans: int  # running loans per account
    problem: bool


# Prague: A (12 clients) visible, B (3) primary-suppressed, C (11) secondary-suppressed.
# south Moravia: D (15) visible.
CELLS = (
    Cell(1, 12, dt.date(1993, 6, 15), "F", None, 10_000, 0, False),
    Cell(1, 3, dt.date(1973, 6, 15), "M", "classic", 1_000, 0, False),
    Cell(1, 11, dt.date(1950, 6, 15), "F", None, 60_000, 1, True),
    Cell(2, 15, dt.date(1984, 6, 15), "M", None, -100, 0, False),
)
TXN_ACCOUNT = 1
TXN_COUNT = 7


def seed(conn: psycopg.Connection[tuple[object, ...]]) -> None:
    conn.execute("CREATE SCHEMA gold")
    for fqn in GOLD_TABLES:
        conn.execute(table_ddl(table(fqn)))  # type: ignore[arg-type]
    conn.execute(
        "INSERT INTO gold.dim_district (district_sk, district_id, name, region, inhabitants)"
        " VALUES (1, 1, 'Hl.m. Praha', 'Prague', 1204953),"
        " (2, 2, 'Brno - mesto', 'south Moravia', 387570)"
    )
    sk = 0
    for cell in CELLS:
        for _ in range(cell.count):
            sk += 1
            conn.execute(
                "INSERT INTO gold.dim_client (client_sk, client_id, birth_date, birth_year,"
                " gender, district_sk, is_inferred) VALUES (%s, %s, %s, %s, %s, %s, false)",
                (sk, 1000 + sk, cell.birth, cell.birth.year, cell.gender, cell.region_sk),
            )
            conn.execute(
                "INSERT INTO gold.dim_account (account_sk, account_id, statement_frequency,"
                " opened_date, district_sk, owner_client_sk, authorised_user_count, card_type,"
                " has_loan, is_inferred) VALUES (%s, %s, 'monthly', '2021-01-01', %s, %s, 0,"
                " %s, %s, false)",
                (sk, 5000 + sk, cell.region_sk, sk, cell.card, cell.loans > 0),
            )
            conn.execute(
                "INSERT INTO gold.agg_account_month (account_sk, month_start, credits_aed,"
                " debits_aed, closing_balance_aed, avg_daily_balance_aed, transaction_count)"
                " VALUES (%s, %s, 100, 50, %s, %s, 2)",
                (sk, MONTH, cell.balance, cell.balance),
            )
            for n in range(cell.loans):
                conn.execute(
                    "INSERT INTO gold.fact_loan (loan_id, account_sk, owner_client_sk,"
                    " granted_date_sk, maturity_date_sk, amount_czk, amount_aed, payment_czk,"
                    " payment_aed, duration_months, payments_made, paid_to_date_czk,"
                    " status_code, status_en, is_problem) VALUES (%s, %s, %s, 20230101,"
                    " 20270101, 1000, 160, 100, 16, 48, 12, 1200, %s, %s, %s)",
                    (
                        sk * 10 + n,
                        sk,
                        sk,
                        "D" if cell.problem else "C",
                        "running, in debt" if cell.problem else "running, on time",
                        cell.problem,
                    ),
                )
    for day in (20240101, 20240102, 20240103):
        conn.execute(
            "INSERT INTO gold.fact_account_balance_daily (date_sk, account_sk,"
            " closing_balance_czk, closing_balance_aed, credits_czk, debits_czk,"
            " transaction_count, is_carried) VALUES (%s, %s, %s, %s, 0, 0, 2, false)",
            (day, TXN_ACCOUNT, day % 100 * 1000, day % 100 * 160),
        )
    for n in range(TXN_COUNT):
        conn.execute(
            "INSERT INTO gold.fact_transaction (trans_id, date_sk, account_sk, owner_client_sk,"
            " district_sk, direction, operation, category, counterparty_bank, amount_czk,"
            " signed_amount_czk, amount_aed, signed_amount_aed, balance_czk, balance_aed,"
            " rate_carried_forward, client_age_at_transaction) VALUES (%s, %s, %s, %s, 1,"
            " 'credit', 'cash credit', 'unspecified', NULL, 100, 100, 16, 16, 1000, 160,"
            " false, 30)",
            (900 + n, 20240101 + n // 3, TXN_ACCOUNT, TXN_ACCOUNT),
        )
    conn.execute(postgres_ddl())  # type: ignore[arg-type]


@pytest.fixture
def gold_dsn(pg_dsn: str) -> Iterator[str]:
    with psycopg.connect(pg_dsn) as conn:
        seed(conn)
    yield pg_dsn
