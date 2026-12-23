"""Errors of model-written SQL, importable without sqlglot or LangGraph (the CLI maps them to
usage errors in commands that never touch SQL, and the Airflow image has neither)."""

from __future__ import annotations

from collections.abc import Sequence

from de_assist.data.errors import DataQueryError


class SqlRejected(DataQueryError, ValueError):
    """Model-written SQL broke a rule; ``problems`` says which, one reason each."""

    def __init__(self, problems: Sequence[str]) -> None:
        self.problems = list(problems)
        super().__init__("; ".join(self.problems) or "rejected")


class SqlUnavailable(ValueError):
    """Model-written SQL was asked for, but it is off (``sql.enabled``) or not configured."""


__all__ = ["SqlRejected", "SqlUnavailable"]
