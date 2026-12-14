"""JSON log lines carrying run_id, pipeline_id and step from the run context."""

from __future__ import annotations

import functools
import json
import logging
import sys
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import IO, Any, ParamSpec, TypeVar

from de_core.runtime.context import current_run, current_step

P = ParamSpec("P")
R = TypeVar("R")

_RESERVED = set(vars(logging.makeLogRecord({})).keys()) | {"message", "asctime"}


class JsonFormatter(logging.Formatter):
    """Format each record as one JSON object on one line."""

    def format(self, record: logging.LogRecord) -> str:
        run = current_run()
        payload: dict[str, Any] = {
            "ts": datetime.fromtimestamp(record.created, UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "run_id": run.run_id if run else None,
            "pipeline_id": run.pipeline_id if run else None,
            "step": current_step(),
        }
        for key, value in vars(record).items():
            if key not in _RESERVED and not key.startswith("_"):
                payload[key] = value
        if record.exc_info:
            payload["exc_info"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def setup_logging(level: int | str = logging.INFO, stream: IO[str] | None = None) -> None:
    """Send all logging through one JSON handler on stdout (or ``stream``)."""
    handler = logging.StreamHandler(stream or sys.stdout)
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    for existing in list(root.handlers):
        root.removeHandler(existing)
    root.addHandler(handler)
    root.setLevel(level)


def get_logger(name: str) -> logging.Logger:
    """A standard logger; formatting comes from ``setup_logging``."""
    return logging.getLogger(name)


class timed:
    """Log ``duration_ms`` for a block or a function.

    Use as ``with timed(log, "extract"):`` or as a decorator ``@timed(log, "extract")``.
    """

    def __init__(self, logger: logging.Logger, what: str, **fields: Any) -> None:
        self.logger = logger
        self.what = what
        self.fields = fields

    @contextmanager
    def _measure(self) -> Iterator[None]:
        start = time.perf_counter()
        status = "ok"
        try:
            yield
        except BaseException:
            status = "error"
            raise
        finally:
            duration_ms = round((time.perf_counter() - start) * 1000, 3)
            self.logger.info(
                "%s finished",
                self.what,
                extra={"duration_ms": duration_ms, "status": status, **self.fields},
            )

    def __enter__(self) -> None:
        self._cm = self._measure()
        self._cm.__enter__()

    def __exit__(self, *exc: Any) -> bool | None:
        return self._cm.__exit__(*exc)

    def __call__(self, func: Callable[P, R]) -> Callable[P, R]:
        @functools.wraps(func)
        def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
            with self._measure():
                return func(*args, **kwargs)

        return wrapper
