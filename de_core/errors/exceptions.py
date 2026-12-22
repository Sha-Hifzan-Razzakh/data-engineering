"""Exception hierarchy shared by every pipeline, with a class for retry decisions."""

from __future__ import annotations

from enum import IntEnum, StrEnum

#: Exit status of a CLI usage error (bad option, missing DSN, a command that doesn't apply):
#: ``EX_USAGE`` from sysexits.h, outside the 0-4 return codes so automation can tell them apart.
EX_USAGE = 64


class ReturnCode(IntEnum):
    """Return code every pipeline step reports (Overview tab, Layers and naming)."""

    SUCCESS = 0
    SUCCESS_WITH_QUARANTINE = 1
    NO_NEW_DATA = 2
    QUALITY_THRESHOLD_BREACHED = 3
    FAILURE = 4


_RUN_STATUS = {
    ReturnCode.SUCCESS: "succeeded",
    ReturnCode.SUCCESS_WITH_QUARANTINE: "succeeded",
    ReturnCode.NO_NEW_DATA: "skipped",
    ReturnCode.QUALITY_THRESHOLD_BREACHED: "failed",
    ReturnCode.FAILURE: "failed",
}


def run_status(code: ReturnCode | int) -> str:
    """The ``ctl.run.status`` of a run that ended with ``code``; every writer of ``ctl.run`` uses
    this: 0 and 1 are ``succeeded``, 2 is ``skipped``, 3 and 4 are ``failed``."""
    return _RUN_STATUS[ReturnCode(code)]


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


class CommandUsageError(DeCoreError):
    """The command can't do what was asked for this pipeline (for example ``engine reprocess``
    on a quarantine table it doesn't support). Raised before any ``ctl.run`` is opened; the CLI
    prints the message and exits 64 (:data:`EX_USAGE`)."""

    error_class = ErrorClass.CONFIG


def exit_code_for(exc: BaseException) -> int:
    """The CLI exit status for an error: 64 for :class:`CommandUsageError`, the error's own
    return code for other de_core errors (2 for a held lock, 3 for a quality breach), else 4."""
    if isinstance(exc, CommandUsageError):
        return EX_USAGE
    if isinstance(exc, DeCoreError) and exc.return_code not in (
        ReturnCode.SUCCESS,
        ReturnCode.SUCCESS_WITH_QUARANTINE,
    ):
        return int(exc.return_code)
    return int(ReturnCode.FAILURE)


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
