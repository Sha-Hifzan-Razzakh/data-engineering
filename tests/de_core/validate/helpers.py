"""Helpers for validation tests: a hand-built stage table and P1 rules bound to an entity."""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path
from typing import Any

import psycopg
from psycopg import sql

from de_core.config import ResolvedEntity
from de_core.validate import RegisteredRule, load_profile
from de_core.validate.engine import add_dq_columns
from tests.de_core.p1 import load_p1

REPO = Path(__file__).resolve().parents[3]
P1_QUALITY = REPO / "specs" / "E1-uae-bank" / "P1-core-banking-batch" / "quality.yaml"
PROFILE = load_profile(P1_QUALITY)

TRANSACTION_DDL = (
    "trans_id integer, account_id integer, trans_date date, type text, operation text,"
    " amount numeric(12,2), balance numeric(12,2), k_symbol text, bank char(2), account text,"
    " _src_updated_at timestamptz"
)


def entity(name: str) -> ResolvedEntity:
    return load_p1().config.entity(name)


def rules(entity_name: str, *ids: str) -> list[RegisteredRule]:
    out = []
    for r in PROFILE.rules:
        if r.id in ids:
            out.append(RegisteredRule(f"e1_p1_core_banking.{r.id}", r.for_entity(entity_name)))
    assert len(out) == len(ids), ids
    return out


def make_stage(
    conn: psycopg.Connection[Any], name: str, ddl: str, rows: Sequence[Sequence[Any]]
) -> str:
    schema, table = name.split(".")
    conn.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(schema)))
    ident = sql.Identifier(schema, table)
    conn.execute(sql.SQL("DROP TABLE IF EXISTS {}").format(ident))
    conn.execute(sql.SQL("CREATE TABLE {} ({})").format(ident, sql.SQL(ddl)))
    if rows:
        marks = sql.SQL(", ").join(sql.Placeholder() * len(rows[0]))
        with conn.cursor() as cur:
            cur.executemany(sql.SQL("INSERT INTO {} VALUES ({})").format(ident, marks), rows)
    add_dq_columns(conn, name)
    return name


def count(conn: psycopg.Connection[Any], query: str, params: Sequence[Any] = ()) -> int:
    row = conn.execute(query, params).fetchone()
    assert row is not None
    return int(row[0])
