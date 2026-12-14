"""Resolve task callables by dotted path, so new sources plug in without factory changes."""

from __future__ import annotations

import importlib
from collections.abc import Callable
from typing import Any

from e1.orchestration.dag_spec import RC_FAILURE, RETURN_CODES

TaskCallable = Callable[..., int]


class TaskCallableError(LookupError):
    """A task's ``callable`` path can't be imported or isn't callable."""


def resolve(dotted: str) -> TaskCallable:
    """Import ``package.module:function`` or ``package.module.function``."""
    module_name, sep, attr = dotted.partition(":")
    if not sep:
        module_name, _, attr = dotted.rpartition(".")
    if not module_name or not attr:
        raise TaskCallableError(f"{dotted!r} is not a dotted path to a function")
    try:
        module = importlib.import_module(module_name)
    except ImportError as exc:
        raise TaskCallableError(f"cannot import {module_name!r} for {dotted!r}: {exc}") from exc
    fn = getattr(module, attr, None)
    if not callable(fn):
        raise TaskCallableError(f"{dotted!r} is not callable")
    return fn  # type: ignore[no-any-return]


def invoke(dotted: str, params: dict[str, Any]) -> int:
    """Run a task callable and check its return code; code 4 raises so the task retries."""
    code = resolve(dotted)(**params)
    if not isinstance(code, int) or isinstance(code, bool) or code not in RETURN_CODES:
        raise TypeError(f"{dotted} must return a return code 0-4, got {code!r}")
    if code == RC_FAILURE:
        raise RuntimeError(f"{dotted} returned code 4 (failure)")
    return code
