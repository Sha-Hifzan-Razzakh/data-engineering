"""Run lock for P5: a Postgres session advisory lock keyed on the pipeline id.

A local helper until E1-PR-11 lands the engine-wide run lock; it follows the same contract
(``pg_try_advisory_lock`` on the pipeline id, a second run exits with return code 2).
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
