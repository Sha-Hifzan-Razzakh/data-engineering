"""Transforms evaluated by Postgres, and the code map seed."""

from __future__ import annotations

from datetime import date
from typing import Any

import psycopg
import pytest
from psycopg import sql

from de_core.config.models import ColumnSpec
from de_core.transform import CompileContext, apply_seed, compile_column, load_seed
from tests.de_core.p1 import P1_PIPELINE

pytestmark = pytest.mark.db
SEED = load_seed(P1_PIPELINE.parent / "code_map.yaml")


def evaluate(
    dsn: str,
    col: ColumnSpec,
    ddl: str,
    rows: list[tuple[Any, ...]],
    stage_columns: frozenset[str] = frozenset(),
) -> list[Any]:
    with psycopg.connect(dsn, autocommit=True) as conn:
        apply_seed(conn, SEED)
        conn.execute("CREATE TEMP TABLE t (" + ddl + ", ord serial)")
        cols = [c.split()[0] for c in ddl.split(",")]
        with conn.cursor() as cur:
            cur.executemany(
                sql.SQL("INSERT INTO t ({}) VALUES ({})").format(
                    sql.SQL(", ").join(sql.Identifier(c) for c in cols),
                    sql.SQL(", ").join(sql.Placeholder() * len(cols)),
                ),
                rows,
            )
        expr = compile_column(col, CompileContext(stage_columns=stage_columns))
        out = conn.execute(sql.SQL("SELECT {} FROM t s ORDER BY ord").format(expr)).fetchall()
    return [r[0] for r in out]


def test_birth_number_date_and_gender(pg_dsn: str) -> None:
    rows = [("706213",), ("450204",), ("406009",), ("360229",)]
    dates = evaluate(
        pg_dsn,
        ColumnSpec(
            source="bn", target="d", type="date", transform="birth_number_to_date(shift_years=28)"
        ),
        "bn char(6)",
        rows,
    )
    # women carry month + 50; 1936-02-29 lands on 1964-02-29 (both leap years)
    assert dates == [date(1998, 12, 13), date(1973, 2, 4), date(1968, 10, 9), date(1964, 2, 29)]
    genders = evaluate(
        pg_dsn,
        ColumnSpec(source="bn", target="g", type="char(1)", transform="birth_number_to_gender"),
        "bn char(6)",
        rows,
    )
    assert genders == ["F", "M", "F", "M"]


@pytest.mark.parametrize(
    ("domain", "default"),
    [
        ("trans_direction", None),
        ("operation", "none"),
        ("k_symbol", "unspecified"),
        ("frequency", None),
        ("disp_type", None),
        ("loan_status", None),
        ("order_symbol", "unspecified"),
    ],
)
def test_translations_per_domain(pg_dsn: str, domain: str, default: str | None) -> None:
    codes = list(SEED[domain])
    rows = [(c,) for c in codes] + [(None,), ("  ",), ("NEZNAMY",)]
    out = evaluate(
        pg_dsn,
        ColumnSpec(
            source="c", target="e", type="text", transform=f"code_map({domain})", default=default
        ),
        "c text",
        rows,
    )
    assert out[: len(codes)] == [SEED[domain][c] for c in codes]
    assert out[len(codes) :] == [default, default, None]  # unknown codes stay NULL


def test_signed_amount_add_months_and_blanks(pg_dsn: str) -> None:
    signed = evaluate(
        pg_dsn,
        ColumnSpec(
            source=["amount", "type"], target="x", type="numeric(12,2)", transform="signed_amount"
        ),
        "amount numeric, type text",
        [(100, "PRIJEM"), (100, "VYDAJ"), (100, "VYBER")],
    )
    assert [float(v) for v in signed] == [100.0, -100.0, -100.0]
    maturity = evaluate(
        pg_dsn,
        ColumnSpec(source=["d", "m"], target="x", type="date", transform="add_months"),
        "d date, m smallint",
        [(date(2021, 1, 31), 12), (date(2024, 2, 29), 24)],
    )
    assert maturity == [date(2022, 1, 31), date(2026, 2, 28)]
    acct = evaluate(
        pg_dsn,
        ColumnSpec(source="a", target="x", type="text", transform="blank_or_zero_to_null"),
        "a text",
        [("",), ("0",), (" 0 ",), ("12345678",), (None,)],
    )
    assert acct == [None, None, None, "12345678", None]


def test_question_mark_and_flag(pg_dsn: str) -> None:
    rows = [("0.29", False), (None, True), ("?", False)]
    values = evaluate(
        pg_dsn,
        ColumnSpec(source="u", target="x", type="numeric(5,2)", transform="question_mark_to_null"),
        "u text, u_missing boolean",
        rows,
    )
    assert [None if v is None else float(v) for v in values] == [0.29, None, None]
    flags = evaluate(
        pg_dsn,
        ColumnSpec(source="u", target="x", type="boolean", transform="is_question_mark"),
        "u text, u_missing boolean",
        rows,
        frozenset({"u_missing"}),
    )
    assert flags == [False, True, True]


def test_seed_is_idempotent_and_replaces_only_its_domains(pg_dsn: str) -> None:
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        n = apply_seed(conn, SEED)
        conn.execute(
            "INSERT INTO silver.code_map (domain, code, english) VALUES"
            " ('other_pipeline', 'X', 'x'), ('k_symbol', 'OLD', 'retired')"
        )
        assert apply_seed(conn, SEED) == n + 1  # OLD gone, other_pipeline kept
        assert apply_seed(conn, SEED) == n + 1
        row = conn.execute("SELECT count(*) FROM silver.code_map WHERE code = 'OLD'").fetchone()
        assert row == (0,)
