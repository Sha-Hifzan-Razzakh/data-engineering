"""Retry decorator with exponential backoff and jitter, plus a deadline helper."""

from __future__ import annotations

import functools
import random
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import ParamSpec, TypeVar

from de_core.errors.exceptions import ErrorClass, classify

P = ParamSpec("P")
R = TypeVar("R")

RetryPredicate = Callable[[BaseException], bool]
AttemptCallback = Callable[[int, BaseException, float], None]


def _default_predicate(exc: BaseException) -> bool:
    return classify(exc) is ErrorClass.TRANSIENT


@dataclass(frozen=True)
class RetryPolicy:
    """How many times to try and how long to wait between tries."""

    max_attempts: int = 3
    base_delay: float = 2.0
    max_delay: float = 60.0
    multiplier: float = 2.0
    jitter: float = 0.1  # fraction of the delay added at random

    def delay(self, attempt: int) -> float:
        """Wait before retry number ``attempt`` (1 = first retry)."""
        raw = min(self.base_delay * self.multiplier ** (attempt - 1), self.max_delay)
        return raw + raw * self.jitter * random.random()


def retry(
    policy: RetryPolicy | None = None,
    *,
    retry_on: tuple[type[BaseException], ...] | RetryPredicate | None = None,
    on_retry: AttemptCallback | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> Callable[[Callable[P, R]], Callable[P, R]]:
    """Retry the wrapped function on retryable errors.

    ``retry_on`` is a tuple of exception types or a predicate; by default only errors
    classified as transient are retried. ``on_retry(attempt, exc, delay)`` runs before
    each wait, which is where callers log.
    """
    pol = policy or RetryPolicy()
    if pol.max_attempts < 1:
        raise ValueError("max_attempts must be at least 1")

    if retry_on is None:
        should_retry: RetryPredicate = _default_predicate
    elif isinstance(retry_on, tuple):
        types = retry_on

        def should_retry(exc: BaseException) -> bool:
            return isinstance(exc, types)
    else:
        should_retry = retry_on

    def decorator(func: Callable[P, R]) -> Callable[P, R]:
        @functools.wraps(func)
        def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
            attempt = 1
            while True:
                try:
                    return func(*args, **kwargs)
                except Exception as exc:
                    if attempt >= pol.max_attempts or not should_retry(exc):
                        raise
                    wait = pol.delay(attempt)
                    if on_retry is not None:
                        on_retry(attempt, exc, wait)
                    sleep(wait)
                    attempt += 1

        return wrapper

    return decorator


class Deadline:
    """A point in time after which work must stop.

    Long loops call ``check()`` between units of work; it raises ``TimeoutError`` once
    the deadline has passed.
    """

    def __init__(self, seconds: float, clock: Callable[[], float] = time.monotonic) -> None:
        if seconds <= 0:
            raise ValueError("seconds must be positive")
        self._clock = clock
        self.seconds = seconds
        self.expires_at = clock() + seconds

    def remaining(self) -> float:
        """Seconds left, never below zero."""
        return max(0.0, self.expires_at - self._clock())

    @property
    def expired(self) -> bool:
        return self.remaining() <= 0.0

    def check(self, what: str = "operation") -> None:
        """Raise ``TimeoutError`` if the deadline has passed."""
        if self.expired:
            raise TimeoutError(f"{what} exceeded its {self.seconds:g}s deadline")
