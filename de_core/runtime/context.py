"""Run context held in contextvars so logs and state writes can find the current run."""

from __future__ import annotations

import uuid
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any


def _new_run_id() -> str:
    return uuid.uuid4().hex


@dataclass(frozen=True)
class RunContext:
    """Identity and parameters of one pipeline run."""

    pipeline_id: str
    run_id: str = field(default_factory=_new_run_id)
    started_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    params: Mapping[str, Any] = field(default_factory=dict)


_run: ContextVar[RunContext | None] = ContextVar("de_core_run", default=None)
_step: ContextVar[str | None] = ContextVar("de_core_step", default=None)


def current_run() -> RunContext | None:
    """The run active in this context, if any."""
    return _run.get()


def current_step() -> str | None:
    """The step active in this context, if any."""
    return _step.get()


@contextmanager
def run_context(
    pipeline_id: str,
    *,
    run_id: str | None = None,
    params: Mapping[str, Any] | None = None,
) -> Iterator[RunContext]:
    """Make a run current for the block; nested calls restore the outer run on exit."""
    ctx = RunContext(
        pipeline_id=pipeline_id,
        run_id=run_id or _new_run_id(),
        params=dict(params or {}),
    )
    token = _run.set(ctx)
    try:
        yield ctx
    finally:
        _run.reset(token)


@contextmanager
def step_context(step: str) -> Iterator[str]:
    """Make a step current for the block."""
    token = _step.set(step)
    try:
        yield step
    finally:
        _step.reset(token)
