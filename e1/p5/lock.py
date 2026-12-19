"""Run lock for P5: a Postgres session advisory lock keyed on the pipeline id.

It follows the contract of the engine's run lock (``de_core.engine.lock``): a
``pg_try_advisory_lock`` per pipeline id, and a second run exits with return code 2. Unlike the
engine's lock it keys on the bare pipeline id and is taken on the caller's connection.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager

import psycopg

_KEY_SQL = "hashtextextended(%s, 0)"


@contextmanager
def pipeline_lock(conn: psycopg.Connection, pipeline_id: str) -> Iterator[bool]:
    """Yield True when this session holds the pipeline lock, False when another run has it.

    The lock is session-scoped, so ``conn`` must stay open for the whole run. It is
    released on exit even if the run raises.
    """
    row = conn.execute(f"SELECT pg_try_advisory_lock({_KEY_SQL})", (pipeline_id,)).fetchone()
    acquired = bool(row and row[0])
    try:
        yield acquired
    finally:
        if acquired:
            conn.execute(f"SELECT pg_advisory_unlock({_KEY_SQL})", (pipeline_id,))
