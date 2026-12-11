"""Exponential reconnect backoff with jitter, reset after a healthy connection."""

from __future__ import annotations

import random
from collections.abc import Callable
from dataclasses import dataclass, field


@dataclass
class Backoff:
    initial: float = 0.5
    maximum: float = 30.0
    factor: float = 2.0
    jitter: float = 0.25
    rand: Callable[[], float] = field(default=random.random, repr=False)
    attempt: int = 0

    def next_delay(self) -> float:
        """Delay before the next attempt: initial * factor**attempt, capped, +/- jitter."""
        base = min(self.maximum, self.initial * (self.factor**self.attempt))
        self.attempt += 1
        spread = base * self.jitter
        return max(0.0, min(self.maximum, base + (self.rand() * 2 - 1) * spread))

    def reset(self) -> None:
        self.attempt = 0
