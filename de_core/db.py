"""Postgres connection and transaction context managers."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager

import psycopg


@contextmanager
def connect(
    dsn: str, *, autocommit: bool = False, application_name: str = "de_core"
) -> Iterator[psycopg.Connection]:
    """Open a connection; roll back anything uncommitted and close on exit."""
    conn = psycopg.connect(dsn, autocommit=autocommit, application_name=application_name)
    try:
        yield conn
    except BaseException:
        if not conn.closed and not autocommit:
            conn.rollback()
        raise
    finally:
        conn.close()


@contextmanager
def transaction(conn: psycopg.Connection) -> Iterator[psycopg.Connection]:
    """Run the block in one transaction: commit on success, roll back on any error."""
    with conn.transaction():
        yield conn
