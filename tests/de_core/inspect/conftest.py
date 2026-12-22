"""The inspector demo database, built once per session by running the real engine."""

from __future__ import annotations

import uuid
from collections.abc import Iterator

import psycopg
import pytest
from psycopg import sql

from de_core.inspect import db
from de_core.inspect.demo import DemoSummary, build_demo
from de_core.inspect.settings import default_repo_root


@pytest.fixture(scope="session")
def demo(pg_server_dsn: str) -> Iterator[DemoSummary]:
    """A fresh database holding the demo scenario (P1 runs, backfills, P2 FDIC)."""
    name = f"t_inspect_{uuid.uuid4().hex[:8]}"
    with psycopg.connect(pg_server_dsn, autocommit=True) as conn:
        conn.execute(
            sql.SQL("CREATE DATABASE {} ENCODING 'UTF8' TEMPLATE template0").format(
                sql.Identifier(name)
            )
        )
    base, _, _ = pg_server_dsn.rpartition("/")
    dsn = f"{base}/{name}"
    try:
        yield build_demo(dsn, repo_root=default_repo_root())
    finally:
        with psycopg.connect(pg_server_dsn, autocommit=True) as conn:
            conn.execute(
                sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name))
            )


@pytest.fixture
def conn(demo: DemoSummary) -> Iterator[psycopg.Connection]:
    """A read-only connection to the demo database (one transaction per test)."""
    with db.connect(demo.dsn) as c:
        yield c
