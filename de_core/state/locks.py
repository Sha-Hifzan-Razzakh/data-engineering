"""Table-level MERGE locks: one transaction-scoped advisory lock per target table.

Backfills run up to three intervals of a DAG at once (``max_active_runs: 3``). Every interval
writes the same shared stage tables (``stage.<entity>``) and MERGEs into the same silver or gold
table, so two intervals must never be between "build the stage" and "MERGE" for the same
table at the same time. Each runner takes :func:`lock_tables` at the start of the transaction
that builds the stage and MERGEs; the lock is released by Postgres when that transaction
commits or rolls back, so a crashed worker can never leave a table locked.

Locks are taken in sorted order, so two runs that touch overlapping sets of tables queue
instead of deadlocking. The key is ``hashtextextended('de_core.merge:<schema.table>', 0)``,
a different namespace from the pipeline run lock in :mod:`de_core.engine.lock`.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

import psycopg

LOCK_PREFIX = "de_core.merge:"

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class TableLockWait:
    """How long a transaction waited for one table's MERGE lock."""

    table: str
    waited_ms: float


def table_lock_key(table: str) -> str:
    """The advisory-lock text key for a target table, e.g. ``de_core.merge:silver.complaint``."""
    return LOCK_PREFIX + table.strip().lower().replace('"', "")


def lock_tables(conn: psycopg.Connection[Any], tables: Iterable[str]) -> list[TableLockWait]:
    """Take the MERGE lock for every table, in sorted order, for the current transaction.

    Must be called inside a transaction (``conn.transaction()`` or a non-autocommit
    connection): ``pg_advisory_xact_lock`` is released at commit or rollback. Blocks until
    each lock is free and logs how long it waited.
    """
    if conn.autocommit and conn.info.transaction_status == psycopg.pq.TransactionStatus.IDLE:
        raise RuntimeError("lock_tables needs an open transaction; use conn.transaction()")
    waits: list[TableLockWait] = []
    for table in sorted({table_lock_key(t) for t in tables if t}):
        started = time.monotonic()
        conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (table,))
        waited = (time.monotonic() - started) * 1000
        name = table.removeprefix(LOCK_PREFIX)
        waits.append(TableLockWait(name, waited))
        if waited >= 50:
            log.info("waited for MERGE lock", extra={"table": name, "waited_ms": round(waited)})
    return waits


def table_lock_held(dsn: str, table: str) -> bool:
    """True if any session currently holds the MERGE lock for ``table`` (tests, status)."""
    with psycopg.connect(dsn, autocommit=True) as conn:
        row = conn.execute(
            "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND granted"
            " AND ((classid::bigint << 32) | objid::bigint)"
            "     = (hashtextextended(%s, 0) & x'ffffffffffffffff'::bigint))",
            (table_lock_key(table),),
        ).fetchone()
    return bool(row and row[0])
