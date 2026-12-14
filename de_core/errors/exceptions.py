"""Exception hierarchy shared by every pipeline, with a class for retry decisions."""

from __future__ import annotations

from enum import IntEnum, StrEnum


class ReturnCode(IntEnum):
    """Return code every pipeline step reports (Overview tab, Layers and naming)."""

    SUCCESS = 0
    SUCCESS_WITH_QUARANTINE = 1
    NO_NEW_DATA = 2
    QUALITY_THRESHOLD_BREACHED = 3
    FAILURE = 4


class ErrorClass(StrEnum):
    """How an error should be handled."""

    TRANSIENT = "transient"  # retry with backoff
    PERMANENT = "permanent"  # fail now, retrying won't help
    DATA = "data"  # bad rows: quarantine or fail the quality gate
    CONFIG = "config"  # fix the configuration, then rerun


class DeCoreError(Exception):
    """Base class for every de_core error."""

    error_class: ErrorClass = ErrorClass.PERMANENT
    return_code: ReturnCode = ReturnCode.FAILURE


class ConfigError(DeCoreError):
    """Invalid or missing pipeline configuration."""

    error_class = ErrorClass.CONFIG


class SourceError(DeCoreError):
    """A source system could not be read."""


class TransientSourceError(SourceError):
    """Temporary source failure (timeout, HTTP 429 or 5xx, dropped connection)."""

    error_class = ErrorClass.TRANSIENT


class PermanentSourceError(SourceError):
    """Source failure that a retry won't fix (HTTP 4xx other than 429, missing table)."""

    error_class = ErrorClass.PERMANENT


class QualityThresholdError(DeCoreError):
    """Quarantined share of a run exceeded its threshold; gold is not written."""

    error_class = ErrorClass.DATA
    return_code = ReturnCode.QUALITY_THRESHOLD_BREACHED


class SchemaDriftError(DeCoreError):
    """A source column was dropped or retyped against the contract."""

    error_class = ErrorClass.PERMANENT


class LockNotAcquiredError(DeCoreError):
    """Another run holds the pipeline lock; this run exits without loading."""

    error_class = ErrorClass.PERMANENT
    return_code = ReturnCode.NO_NEW_DATA


_TRANSIENT_BUILTINS: tuple[type[BaseException], ...] = (
    TimeoutError,
    ConnectionError,
)


def classify(exc: BaseException) -> ErrorClass:
    """Return the handling class for any exception.

    de_core errors carry their own class; common transient built-ins (timeouts, dropped
    connections) and psycopg operational errors count as transient; anything else is
    permanent.
    """
    if isinstance(exc, DeCoreError):
        return exc.error_class
    if isinstance(exc, _TRANSIENT_BUILTINS):
        return ErrorClass.TRANSIENT
    module = type(exc).__module__
    if module.startswith("psycopg") and type(exc).__name__ in {
        "OperationalError",
        "SerializationFailure",
        "DeadlockDetected",
    }:
        return ErrorClass.TRANSIENT
    return ErrorClass.PERMANENT
