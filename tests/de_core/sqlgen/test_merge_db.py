"""The generated statements run on Postgres 16 and behave as the spec says."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import psycopg
import pytest
from psycopg import sql

from de_core.config import ResolvedEntity
from de_core.sqlgen import (
    build_merge,
    build_row_hash,
    build_silver_ddl,
    build_soft_delete,
    build_staging_ddl,
    staging_table,
)
from de_core.state.migrate import upgrade
from tests.de_core.p1 import load_p1

pytestmark = pytest.mark.db

T0 = datetime(2026, 1, 5, 9, 0, tzinfo=UTC)
COLUMNS = (
    "trans_id, account_id, trans_date, direction, type_code, operation_en, category_en,"
    " amount_czk, signed_amount_czk, balance_czk, counterparty_bank, counterparty_account,"
    " _src_updated_at, _run_id, _source_ref"
)


def _row(trans_id: int, amount: float, updated: datetime, run_id: int = 1) -> tuple[object, ...]:
    return (
        trans_id,
        10,
        "2026-01-05",
        "debit",
        "VYDAJ",
        "cash withdrawal",
        "unspecified",
        amount,
        -amount,
        1000 - amount,
        None,
        None,
        updated,
        run_id,
        f"test:{trans_id}",
    )


def _stage(
    conn: psycopg.Connection, entity: ResolvedEntity, rows: list[tuple[object, ...]]
) -> None:
    conn.execute(sql.SQL("TRUNCATE {}").format(staging_table(entity)))
    with conn.cursor() as cur:
        cur.executemany(
            sql.SQL(
                "INSERT INTO {} ("
                + COLUMNS
                + ", _row_hash) VALUES ("
                + ", ".join(["%s"] * 15)
                + ", repeat('0', 64))"
            ).format(staging_table(entity)),
            rows,
        )
    conn.execute(
        sql.SQL("UPDATE {} AS s SET _row_hash = {}").format(
            staging_table(entity), build_row_hash(entity.hash_columns, "s")
        )
    )


def _merge(conn: psycopg.Connection, entity: ResolvedEntity) -> int:
    return conn.execute(build_merge(entity)).rowcount


def _silver(conn: psycopg.Connection) -> dict[int, tuple[object, ...]]:
    rows = conn.execute(
        "SELECT trans_id, amount_czk, _src_updated_at, is_deleted, _run_id FROM silver.transaction"
    ).fetchall()
    return {int(r[0]): r[1:] for r in rows}


def test_generated_merge_runs_and_newer_change_wins(pg_dsn: str) -> None:
    upgrade(pg_dsn)
    entity = load_p1().config.entity("transaction")
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        conn.execute(build_silver_ddl(entity))
        conn.execute(build_staging_ddl(entity))

        _stage(conn, entity, [_row(1, 100, T0), _row(2, 50, T0)])
        assert _merge(conn, entity) == 2
        assert {k: v[0] for k, v in _silver(conn).items()} == {1: 100, 2: 50}

        # Rerun of the same batch changes nothing.
        assert _merge(conn, entity) == 0

        # An older version arriving late doesn't overwrite the newer one.
        _stage(conn, entity, [_row(1, 999, T0 - timedelta(hours=1), run_id=2)])
        assert _merge(conn, entity) == 0
        assert _silver(conn)[1][0] == 100

        # A newer version with different content wins.
        _stage(conn, entity, [_row(1, 120, T0 + timedelta(hours=1), run_id=3)])
        assert _merge(conn, entity) == 1
        assert _silver(conn)[1][0] == 120 and _silver(conn)[1][3] == 3

        # A newer timestamp with identical content is skipped by the hash diff.
        _stage(conn, entity, [_row(1, 120, T0 + timedelta(hours=2), run_id=4)])
        assert _merge(conn, entity) == 0


def test_soft_delete_and_reappearance(pg_dsn: str) -> None:
    upgrade(pg_dsn)
    entity = load_p1().config.entity("transaction")
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        conn.execute(build_silver_ddl(entity))
        conn.execute(build_staging_ddl(entity))
        _stage(conn, entity, [_row(1, 100, T0), _row(2, 50, T0)])
        _merge(conn, entity)

        conn.execute("CREATE TABLE stage.transaction_keys (trans_id bigint PRIMARY KEY)")
        conn.execute("INSERT INTO stage.transaction_keys VALUES (1)")
        stmt = build_soft_delete(entity, "stage.transaction_keys")
        assert conn.execute(stmt, {"run_id": 7}).rowcount == 1
        assert _silver(conn)[2][2] is True and _silver(conn)[2][3] == 7
        assert conn.execute(stmt, {"run_id": 8}).rowcount == 0  # already flagged

        _stage(conn, entity, [_row(2, 55, T0 + timedelta(days=1), run_id=9)])
        assert _merge(conn, entity) == 1
        assert _silver(conn)[2][2] is False


@pytest.mark.parametrize(
    "name", ["account", "client", "disposition", "loan", "card", "standing_order", "district"]
)
def test_generated_ddl_and_merge_compile_for_every_entity(pg_dsn: str, name: str) -> None:
    upgrade(pg_dsn)
    entity = load_p1().config.entity(name)
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        conn.execute(build_silver_ddl(entity))
        conn.execute(build_staging_ddl(entity))
        assert _merge(conn, entity) == 0
