"""Gold steps the engine runs after silver, registered per pipeline id.

``de_core`` knows nothing about any epic's gold tables. An epic registers a callable for its
pipeline (``register_gold_step``); the engine calls it inside its run transaction, after the
silver MERGE and before the watermark moves, on the engine's connection and run id.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Protocol

import psycopg

from de_core.errors import ReturnCode


@dataclass
class GoldOutcome:
    """What a gold step did. ``steps`` is how many ``ctl.step_log`` rows it wrote."""

    return_code: ReturnCode
    rows: int = 0
    steps: int = 0
    message: str = ""
    #: runs after the engine commits (outside the transaction), e.g. ANALYZE
    after_commit: Callable[[psycopg.Connection[Any]], None] | None = None


class GoldStep(Protocol):
    def __call__(
        self,
        conn: psycopg.Connection[Any],
        *,
        run_id: int,
        start_no: int,
        rebuild: bool,
    ) -> GoldOutcome: ...


_GOLD: dict[str, GoldStep] = {}


def register_gold_step(pipeline_id: str, step: GoldStep) -> None:
    _GOLD[pipeline_id] = step


def gold_step_for(pipeline_id: str) -> GoldStep | None:
    return _GOLD.get(pipeline_id)
