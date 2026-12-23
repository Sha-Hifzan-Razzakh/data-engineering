"""Errors of the data-query layer (docs/assist/SPEC.md section 4.3).

The planner and the API tell a caller's mistake (unknown name, bad params) apart from a
database failure: the first two are ``DataQueryError`` subclasses, the second is whatever
psycopg raised.
"""

from __future__ import annotations


class DataQueryError(Exception):
    """Base of every error the query layer raises on purpose."""


class UnknownQuery(DataQueryError, KeyError):
    """No query of that name in the catalog."""

    def __str__(self) -> str:
        return str(self.args[0]) if self.args else "unknown query"


class QueryParamsError(DataQueryError, ValueError):
    """The params do not validate against the query's params model."""
