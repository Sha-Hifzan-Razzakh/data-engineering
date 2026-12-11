"""Pipeline run lock: one Postgres session-level advisory lock per pipeline id.

The lock lives on its own connection for the length of the run, so it is released when the run
ends or when the process dies (the session closes). Every entry point that writes a pipeline's
silver or gold (``engine run``, ``engine gold dims|facts``) takes the same lock, so they never
overlap. The key is ``hashtextextended('de_core.pipeline:<pipeline_id>', 0)``.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

import psycopg

from de_core.errors import LockNotAcquiredError

LOCK_PREFIX = "de_core.pipeline:"


def lock_key(pipeline_id: str) -> str:
    return LOCK_PREFIX + pipeline_id


def try_lock(conn: psycopg.Connection[Any], pipeline_id: str) -> bool:
    row = conn.execute(
        "SELECT pg_try_advisory_lock(hashtextextended(%s, 0))", (lock_key(pipeline_id),)
    ).fetchone()
    return bool(row and row[0])


def unlock(conn: psycopg.Connection[Any], pipeline_id: str) -> None:
    conn.execute("SELECT pg_advisory_unlock(hashtextextended(%s, 0))", (lock_key(pipeline_id),))


def is_locked(dsn: str, pipeline_id: str) -> bool:
    """True if any session holds the pipeline's lock (for tests and status checks)."""
    with psycopg.connect(dsn, autocommit=True) as conn:
        row = conn.execute(
            "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND granted"
            " AND ((classid::bigint << 32) | objid::bigint)"
            "     = (hashtextextended(%s, 0) & x'ffffffffffffffff'::bigint))",
            (lock_key(pipeline_id),),
        ).fetchone()
    return bool(row and row[0])


@contextmanager
def pipeline_lock(dsn: str, pipeline_id: str) -> Iterator[psycopg.Connection[Any]]:
    """Hold the pipeline lock for the block; raises :class:`LockNotAcquiredError` if taken."""
    conn = psycopg.connect(dsn, autocommit=True, application_name="de_core.lock")
    try:
        if not try_lock(conn, pipeline_id):
            raise LockNotAcquiredError(f"another run holds the lock for pipeline {pipeline_id!r}")
        try:
            yield conn
        finally:
            unlock(conn, pipeline_id)
    finally:
        conn.close()
