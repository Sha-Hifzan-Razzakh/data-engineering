"""Revision 0003 adds ctl.api_extract and ctl.schema_snapshot and removes them on downgrade."""

from __future__ import annotations

import psycopg
import pytest

from de_core.state import migrate

pytestmark = pytest.mark.db

TABLES = {"api_extract", "schema_snapshot"}


def _ctl_tables(dsn: str) -> set[str]:
    with psycopg.connect(dsn) as conn:
        rows = conn.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = 'ctl'"
        ).fetchall()
    return {r[0] for r in rows}


def test_0003_upgrade_downgrade_upgrade(pg_dsn: str) -> None:
    migrate.upgrade(pg_dsn, "0003")
    assert _ctl_tables(pg_dsn) >= TABLES
    migrate.downgrade(pg_dsn, "0001")
    assert not (_ctl_tables(pg_dsn) & TABLES)
    migrate.upgrade(pg_dsn, "0003")
    assert _ctl_tables(pg_dsn) >= TABLES


def test_snapshot_rejects_unknown_status(pg_dsn: str) -> None:
    migrate.upgrade(pg_dsn, "0003")
    with psycopg.connect(pg_dsn) as conn, pytest.raises(psycopg.errors.CheckViolation):
        conn.execute(
            "INSERT INTO ctl.schema_snapshot VALUES ('s', 'e', 'f', 'string', 1, 1, 'renamed')"
        )
