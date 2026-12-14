"""Bronze: DDL, append via COPY, row hash, append-only enforcement."""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from datetime import UTC, date, datetime
from decimal import Decimal

import psycopg
import pytest
from psycopg import sql

from de_core.errors import ConfigError
from de_core.load import ensure_bronze
from de_core.load.bronze import append_batch, build_bronze_ddl
from de_core.metadata import ColumnInfo
from de_core.sqlgen import render

COLUMNS = [
    ColumnInfo("trans_id", "integer", True, 1),
    ColumnInfo("trans_date", "date", True, 2),
    ColumnInfo("amount", "numeric(12,2)", True, 3),
    ColumnInfo("k_symbol", "text", True, 4),
]
TS = datetime(2021, 1, 3, 12, 0, tzinfo=UTC)


def _rows() -> list[dict[str, object]]:
    return [
        {"trans_id": 1, "trans_date": date(2021, 1, 1), "amount": Decimal("10.50"),
         "k_symbol": None, "_src_updated_at": TS},
        {"trans_id": 2, "trans_date": date(2021, 1, 2), "amount": Decimal("7.00"),
         "k_symbol": "UROK", "_src_updated_at": TS},
    ]  # fmt: skip


def test_ddl_keeps_source_types_and_adds_audit_columns() -> None:
    text = render(build_bronze_ddl("bronze.berka__trans", COLUMNS))
    assert text.startswith('CREATE TABLE IF NOT EXISTS "bronze"."berka__trans"')
    assert '"amount" numeric(12,2)' in text and "NOT NULL" not in text.split('"_run_id"')[0]
    for col in ("_run_id", "_ingested_at", "_source_ref", "_row_hash", "_src_updated_at"):
        assert f'"{col}"' in text


def test_ddl_rejects_audit_name_clash() -> None:
    with pytest.raises(ConfigError, match="clash"):
        build_bronze_ddl("bronze.x", [ColumnInfo("_run_id", "bigint", True, 1)])


@pytest.fixture
def conn(pg_dsn: str) -> Iterator[psycopg.Connection]:
    with psycopg.connect(pg_dsn, autocommit=True) as c:
        c.execute("CREATE SCHEMA bronze")
        yield c


@pytest.mark.db
def test_append_counts_rows_and_hashes_like_silver(conn: psycopg.Connection) -> None:
    bronze = ensure_bronze(conn, "bronze.berka__trans", COLUMNS)
    assert append_batch(conn, bronze, _rows(), run_id=7, source_ref="src.transaction[a,b]") == 2
    assert append_batch(conn, bronze, _rows()[:1], run_id=8, source_ref="src.transaction[b,c]") == 1
    rows = conn.execute(
        "SELECT trans_id, _run_id, _source_ref, _row_hash,"
        " encode(sha256(convert_to(jsonb_build_array(trans_id, trans_date, amount, k_symbol)"
        "::text, 'UTF8')), 'hex'), _src_updated_at"
        " FROM bronze.berka__trans ORDER BY _run_id, trans_id"
    ).fetchall()
    assert [(r[0], r[1]) for r in rows] == [(1, 7), (2, 7), (1, 8)]
    assert all(r[3] == r[4] for r in rows)  # same expression silver uses
    assert rows[0][3] == rows[2][3]  # identical content, identical hash
    assert rows[0][5] == TS and rows[0][2] == "src.transaction[a,b]"


@pytest.mark.db
def test_ensure_is_idempotent_and_adds_new_columns(conn: psycopg.Connection) -> None:
    ensure_bronze(conn, "bronze.berka__trans", COLUMNS)
    again = ensure_bronze(
        conn, "bronze.berka__trans", [*COLUMNS, ColumnInfo("bank", "character(2)", True, 5)]
    )
    assert again.added_columns == ("bank",)
    cols = [r[0] for r in conn.execute(
        "SELECT column_name FROM information_schema.columns"
        " WHERE table_schema = 'bronze' AND table_name = 'berka__trans' ORDER BY ordinal_position"
    ).fetchall()]  # fmt: skip
    assert cols[-1] == "bank" and "_row_hash" in cols


@pytest.mark.db
def test_update_on_bronze_is_refused(conn: psycopg.Connection) -> None:
    role = f"e1_app_{uuid.uuid4().hex[:8]}"
    conn.execute(sql.SQL("CREATE ROLE {} NOLOGIN").format(sql.Identifier(role)))
    try:
        bronze = ensure_bronze(conn, "bronze.berka__trans", COLUMNS, app_role=role)
        append_batch(conn, bronze, _rows(), run_id=1, source_ref="t")
        # the app role may read and insert, but not change or remove rows
        conn.execute(sql.SQL("SET ROLE {}").format(sql.Identifier(role)))
        assert conn.execute("SELECT count(*) FROM bronze.berka__trans").fetchone() == (2,)
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("UPDATE bronze.berka__trans SET amount = 0")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("DELETE FROM bronze.berka__trans")
        conn.execute("RESET ROLE")
        # even the owner is stopped by the append-only trigger
        with pytest.raises(psycopg.errors.InsufficientPrivilege, match="append-only"):
            conn.execute("UPDATE bronze.berka__trans SET amount = 0")
        with pytest.raises(psycopg.errors.InsufficientPrivilege, match="append-only"):
            conn.execute("TRUNCATE bronze.berka__trans")
        assert conn.execute("SELECT sum(amount) FROM bronze.berka__trans").fetchone() == (
            Decimal("17.50"),
        )
    finally:
        conn.execute("RESET ROLE")
        conn.execute(sql.SQL("DROP OWNED BY {}").format(sql.Identifier(role)))
        conn.execute(sql.SQL("DROP ROLE {}").format(sql.Identifier(role)))
