"""A spy around :func:`de_core.state.locks.lock_tables` for the parallel-MERGE tests.

It calls the real lock, records when it was granted, then holds it ``hold`` seconds. Under the
lock, grants on the same table can never be closer than ``hold`` apart; without it, parallel
intervals would all be granted at once.
"""

from __future__ import annotations

import itertools
import threading
import time
from collections.abc import Sequence
from typing import Any

from de_core.state import locks


class LockSpy:
    def __init__(self, hold: float = 0.3) -> None:
        self.hold = hold
        self.grants: list[tuple[float, tuple[str, ...]]] = []
        self._guard = threading.Lock()

    def __call__(self, conn: Any, tables: Sequence[str]) -> list[locks.TableLockWait]:
        waits = locks.lock_tables(conn, tables)
        with self._guard:
            self.grants.append((time.monotonic(), tuple(sorted(t for t in tables if t))))
        time.sleep(self.hold)
        return waits

    def tables(self) -> set[str]:
        return {t for _, ts in self.grants for t in ts}

    def assert_serialised(self, table: str) -> None:
        times = sorted(at for at, ts in self.grants if table in ts)
        assert len(times) >= 2, f"expected parallel grants on {table}, got {len(times)}"
        gaps = [b - a for a, b in itertools.pairwise(times)]
        assert min(gaps) >= self.hold - 0.02, f"MERGEs on {table} interleaved: gaps {gaps}"
