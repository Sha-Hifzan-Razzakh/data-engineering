"""Shared helpers: identifier checks and the SQL runner protocol."""

from __future__ import annotations

import re
from collections.abc import Sequence
from typing import Any, Protocol

_IDENT = re.compile(r"^[a-z][a-z0-9_]*$")
_COLUMN = re.compile(r"^[a-z_][a-z0-9_]*$")


class SqlRunner(Protocol):
    """Anything that can run Spark SQL: a SparkSession wrapper in jobs, a fake in tests."""

    def execute(self, statement: str) -> None:
        """Run a statement that returns nothing useful."""

    def query(self, statement: str) -> Sequence[Sequence[Any]]:
        """Run a query and return its rows."""


def ident(name: str) -> str:
    """Return a validated lower-case identifier (catalog, schema or table part)."""
    if not _IDENT.fullmatch(name):
        raise ValueError(f"invalid identifier {name!r}: lower-case letters, digits and _ only")
    return name


def column(name: str) -> str:
    """Return a back-quoted, validated column name (audit columns may start with _)."""
    if not _COLUMN.fullmatch(name):
        raise ValueError(f"invalid column {name!r}")
    return f"`{name}`"


def fqn(catalog: str, schema: str, table: str) -> str:
    """Three-part name with every part validated."""
    return f"{ident(catalog)}.{ident(schema)}.{ident(table)}"


def sql_literal(value: object) -> str:
    """Render a Python value as a Spark SQL literal for log inserts."""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int | float):
        return repr(value)
    text = str(value).replace("\\", "\\\\").replace("'", "\\'")
    return f"'{text}'"


class SparkRunner:
    """SqlRunner backed by a SparkSession (used inside Databricks jobs)."""

    def __init__(self, spark: Any) -> None:
        self._spark = spark

    def execute(self, statement: str) -> None:
        self._spark.sql(statement)

    def query(self, statement: str) -> Sequence[Sequence[Any]]:
        return [tuple(row) for row in self._spark.sql(statement).collect()]
