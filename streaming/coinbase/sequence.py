"""Per-connection sequence tracking for the Coinbase feed.

`sequence_num` increases by one for every message on a websocket connection, across all
channels. A jump means messages were lost; a repeat or step back means a duplicate or reorder.
A new connection starts a new sequence, so the tracker is reset on reconnect.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime


@dataclass(frozen=True)
class Gap:
    connection_id: str
    expected: int
    received: int
    detected_at: datetime

    @property
    def missing(self) -> int:
        return self.received - self.expected


@dataclass
class SequenceTracker:
    connection_id: str
    last: int | None = None
    gaps: int = 0
    missing_messages: int = 0
    out_of_order: int = 0
    history: list[Gap] = field(default_factory=list)

    def observe(self, sequence_num: int) -> Gap | None:
        """Record one sequence number; return a Gap when messages were skipped."""
        if self.last is None:
            self.last = sequence_num
            return None
        expected = self.last + 1
        if sequence_num == expected:
            self.last = sequence_num
            return None
        if sequence_num < expected:
            self.out_of_order += 1
            return None
        gap = Gap(self.connection_id, expected, sequence_num, datetime.now(UTC))
        self.gaps += 1
        self.missing_messages += gap.missing
        self.history.append(gap)
        self.last = sequence_num
        return gap
