"""Fixtures of the CLI tests.

The CLI tests get their own demo database (not the one ``tests/assist/graph`` and
``tests/assist/api`` share): they run the scheduled recipes with default params and ask the same
kind of questions, which would turn those tests' fresh recipe runs into reused ones.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator

import psycopg
import pytest
from psycopg import sql

from de_core.inspect.demo import DemoSummary, build_demo
from de_core.inspect.settings import default_repo_root
from tests.assist.graph.fixtures import _no_tiktoken

__all__ = ["_no_tiktoken", "cli_demo"]


@pytest.fixture(scope="module")
def cli_demo(pg_server_dsn: str) -> Iterator[DemoSummary]:
    """A demo database built by the real engine, migrated to head, for one test module."""
    name = f"t_assist08_{uuid.uuid4().hex[:8]}"
    with psycopg.connect(pg_server_dsn, autocommit=True) as conn:
        conn.execute(
            sql.SQL("CREATE DATABASE {} ENCODING 'UTF8' TEMPLATE template0").format(
                sql.Identifier(name)
            )
        )
    base, _, _ = pg_server_dsn.rpartition("/")
    try:
        yield build_demo(f"{base}/{name}", repo_root=default_repo_root())
    finally:
        with psycopg.connect(pg_server_dsn, autocommit=True) as conn:
            conn.execute(
                sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name))
            )
