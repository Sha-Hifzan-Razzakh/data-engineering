from __future__ import annotations

import psycopg
import pytest

from de_core.config.models import Discovery
from de_core.errors import SchemaDriftError
from de_core.metadata import (
    ColumnInfo,
    compare_schema,
    discover_tables,
    filter_columns,
    projection,
    read_columns,
    read_primary_key,
)
from de_core.metadata.discovery import match_tables
from tests.de_core.p1 import load_p1


def test_match_tables_applies_include_and_exclude() -> None:
    names = ["account", "card", "outbox", "replay_clock", "transaction"]
    d = Discovery(include_tables=["*"], exclude_tables=["replay_clock", "outbox"])
    assert match_tables(names, d) == ["account", "card", "transaction"]
    d2 = Discovery(include_tables=["acc*", "trans*"])
    assert match_tables(names, d2) == ["account", "transaction"]


def test_filter_columns_drops_technical_columns() -> None:
    cols = [
        ColumnInfo("trans_id", "integer", False, 1),
        ColumnInfo("_internal", "text", True, 2),
        ColumnInfo("amount", "numeric(12,2)", False, 3),
    ]
    assert [c.name for c in filter_columns(cols, ["^_"])] == ["trans_id", "amount"]


def test_projection_is_ordered_and_unique() -> None:
    trans = load_p1().config.entity("transaction").entity
    cols = projection(trans)
    assert cols[0] == "trans_id"
    assert cols.count("type") == 1 and cols.count("amount") == 1
    assert "updated_at" not in cols


@pytest.mark.db
def test_catalog_reads_columns_pk_and_discovers_tables(pg_dsn: str) -> None:
    with psycopg.connect(pg_dsn) as conn:
        conn.execute("CREATE SCHEMA src")
        conn.execute(
            "CREATE TABLE src.loan (loan_id integer PRIMARY KEY, amount numeric(12,2) NOT NULL,"
            " status char(1), updated_at timestamptz)"
        )
        conn.execute("CREATE TABLE src.replay_clock (id smallint PRIMARY KEY)")
        conn.execute("CREATE TABLE src.pair (a int, b int, PRIMARY KEY (b, a))")
        cols = read_columns(conn, "src", "loan")
        assert [(c.name, c.data_type, c.nullable) for c in cols] == [
            ("loan_id", "integer", False),
            ("amount", "numeric(12,2)", False),
            ("status", "character(1)", True),
            ("updated_at", "timestamp with time zone", True),
        ]
        assert read_primary_key(conn, "src", "loan") == ["loan_id"]
        assert read_primary_key(conn, "src", "pair") == ["b", "a"]
        assert read_columns(conn, "src", "missing") == []
        d = Discovery(exclude_tables=["replay_clock"])
        assert discover_tables(conn, "src", d) == ["loan", "pair"]


def test_projection_raises_on_dropped_source_column() -> None:
    loan = load_p1().config.entity("loan").entity
    live = [ColumnInfo(n, "text", True, i) for i, n in enumerate(["loan_id", "account_id"], 1)]
    with pytest.raises(SchemaDriftError, match="mapped columns missing from source: granted_date"):
        projection(loan, live)


def test_compare_schema_reports_new_missing_and_retyped() -> None:
    card = load_p1().config.entity("card").entity
    live = [
        ColumnInfo("card_id", "integer", False, 1),
        ColumnInfo("disp_id", "integer", False, 2),
        ColumnInfo("type", "character varying(10)", False, 3),
        ColumnInfo("issued_date", "date", False, 4),
        ColumnInfo("updated_at", "timestamptz", False, 5),
        ColumnInfo("network", "text", True, 6),
    ]
    diff = compare_schema(
        card, live, {"type": "text", "card_id": "integer"}, ignore=["updated_at", "created_at"]
    )
    assert diff.missing == []
    assert diff.new == ["network"] and diff.new_nullable == ["network"]
    assert diff.retyped == {"type": ("text", "character varying(10)")}
    assert diff.breaking
    clean = compare_schema(card, live[:5], ignore=["updated_at"])
    assert not clean.breaking and clean.new == []
