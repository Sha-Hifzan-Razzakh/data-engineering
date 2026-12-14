"""A small thread-safe connection pool and the per-request read-only transaction."""

from __future__ import annotations

import queue
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

import psycopg
from psycopg.rows import dict_row

DictConnection = psycopg.Connection[dict[str, Any]]


class ConnectionPool:
    """Keeps up to ``max_size`` open connections; callers wait when all are in use."""

    def __init__(self, dsn: str, max_size: int = 5, timeout_s: float = 10.0) -> None:
        self._dsn = dsn
        self._max = max_size
        self._timeout = timeout_s
        self._idle: queue.LifoQueue[DictConnection] = queue.LifoQueue()
        self._created = 0
        self._lock = threading.Lock()

    def _acquire(self) -> DictConnection:
        try:
            return self._idle.get_nowait()
        except queue.Empty:
            pass
        with self._lock:
            if self._created < self._max:
                self._created += 1
                try:
                    return psycopg.connect(self._dsn, row_factory=dict_row)
                except Exception:
                    self._created -= 1
                    raise
        return self._idle.get(timeout=self._timeout)

    def _release(self, conn: DictConnection) -> None:
        if conn.closed or conn.info.transaction_status != psycopg.pq.TransactionStatus.IDLE:
            conn.close()
            with self._lock:
                self._created -= 1
            return
        self._idle.put(conn)

    @contextmanager
    def connection(self) -> Iterator[DictConnection]:
        conn = self._acquire()
        try:
            yield conn
        finally:
            self._release(conn)

    def close(self) -> None:
        while True:
            try:
                self._idle.get_nowait().close()
            except queue.Empty:
                break
        with self._lock:
            self._created = 0


@contextmanager
def read_only_transaction(
    pool: ConnectionPool, statement_timeout_ms: int
) -> Iterator[DictConnection]:
    """A read-only transaction with a per-request statement timeout (query workload guard)."""
    with pool.connection() as conn, conn.transaction():
        conn.execute("SET TRANSACTION READ ONLY")
        conn.execute(
            "SELECT set_config('statement_timeout', %s, true)", (str(statement_timeout_ms),)
        )
        yield conn
