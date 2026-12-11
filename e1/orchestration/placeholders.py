"""Placeholder task callables so every DAG parses and runs before its source PR lands.

Each logs what it stands in for and returns 0. PRs 15-19 replace them with real steps.
"""

from __future__ import annotations

import logging
from typing import Any

log = logging.getLogger(__name__)


def placeholder(step: str = "unnamed", **params: Any) -> int:
    """Stand-in for a real step: log the step and its parameters, return success."""
    log.info("placeholder step %s params=%s", step, params)
    return 0


def returns(code: int = 0, **params: Any) -> int:
    """Return a fixed code; used by tests to drive the short-circuit gate."""
    log.info("fixed return code %s params=%s", code, params)
    return code
