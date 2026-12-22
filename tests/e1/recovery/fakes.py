"""A recording SqlRunner for recovery tests."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from typing import Any

Responder = Callable[[str], Sequence[Sequence[Any]]]


class FakeRunner:
    def __init__(self, responder: Responder | None = None) -> None:
        self.executed: list[str] = []
        self.queries: list[str] = []
        self._responder = responder or (lambda _sql: [(0,)])

    def execute(self, statement: str) -> None:
        self.executed.append(statement)

    def query(self, statement: str) -> Sequence[Sequence[Any]]:
        self.queries.append(statement)
        return self._responder(statement)

    @property
    def mutations(self) -> list[str]:
        """Statements that change data (not log inserts)."""
        return [
            s
            for s in self.executed + self.queries
            if s.startswith(("DELETE", "VACUUM", "DROP", "CREATE OR REPLACE"))
        ]
