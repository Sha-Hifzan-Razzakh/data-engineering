"""Read-only database access for the inspector, plus small query and JSON helpers.

Every read runs inside :func:`read_only`: one transaction, ``SET TRANSACTION READ ONLY``, a
10 s statement timeout and the session time zone set to UTC, always rolled back. Connections
must be in autocommit mode so the transaction is a real ``BEGIN`` (not a savepoint).
"""

from __future__ import annotations

import base64
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from typing import Any, LiteralString
from uuid import UUID

import psycopg
from psycopg import sql
from psycopg.rows import dict_row

from de_core.inspect.errors import BadRequest

STATEMENT_TIMEOUT = "10s"
APPLICATION_NAME = "de_core.inspect"

Query = LiteralString | sql.SQL | sql.Composed
Row = dict[str, Any]


@contextmanager
def read_only(
    conn: psycopg.Connection[Any], *, timeout: str = STATEMENT_TIMEOUT
) -> Iterator[psycopg.Connection[Any]]:
    """Run the block in a read-only transaction with a statement timeout; always roll back."""
    if not conn.autocommit:
        raise ValueError("read_only needs an autocommit connection")
    with conn.transaction(force_rollback=True):
        conn.execute("SET TRANSACTION READ ONLY")
        conn.execute(
            "SELECT set_config('statement_timeout', %s, true), set_config('TimeZone', 'UTC', true)",
            (timeout,),
        )
        yield conn


@contextmanager
def connect(dsn: str, *, timeout: str = STATEMENT_TIMEOUT) -> Iterator[psycopg.Connection[Any]]:
    """A new connection already inside :func:`read_only`; closed on exit."""
    with (
        psycopg.connect(dsn, autocommit=True, application_name=APPLICATION_NAME) as conn,
        read_only(conn, timeout=timeout),
    ):
        yield conn


def fetch_all(conn: psycopg.Connection[Any], query: Query, params: Any = None) -> list[Row]:
    with conn.cursor(row_factory=dict_row) as cur:
        return cur.execute(query, params).fetchall()


def fetch_one(conn: psycopg.Connection[Any], query: Query, params: Any = None) -> Row | None:
    with conn.cursor(row_factory=dict_row) as cur:
        return cur.execute(query, params).fetchone()


def scalar(conn: psycopg.Connection[Any], query: Query, params: Any = None) -> Any:
    row = conn.execute(query, params).fetchone()
    return None if row is None else row[0]


def qualified(name: str) -> sql.Composed:
    """``schema.table`` as a quoted identifier."""
    return sql.SQL(".").join(sql.Identifier(p) for p in name.split("."))


def table_exists(conn: psycopg.Connection[Any], name: str | None) -> bool:
    if not name:
        return False
    return scalar(conn, "SELECT to_regclass(%s) IS NOT NULL", (name,)) is True


def table_columns(conn: psycopg.Connection[Any], name: str) -> list[tuple[str, str]]:
    """``(column, type)`` in table order, types as ``format_type`` prints them."""
    rows = conn.execute(
        "SELECT a.attname, format_type(a.atttypid, a.atttypmod) FROM pg_attribute a"
        " WHERE a.attrelid = to_regclass(%s) AND a.attnum > 0 AND NOT a.attisdropped"
        " ORDER BY a.attnum",
        (name,),
    ).fetchall()
    return [(str(r[0]), str(r[1])) for r in rows]


# --- JSON helpers -----------------------------------------------------------------------------


def iso(value: datetime | date | None) -> str | None:
    """ISO 8601; timestamps keep their offset."""
    return None if value is None else value.isoformat()


def duration_ms(start: datetime | None, end: datetime | None) -> int | None:
    if start is None or end is None:
        return None
    return int((end - start).total_seconds() * 1000)


def num(value: Any) -> float | None:
    return None if value is None else float(value)


def jsonable(value: Any) -> Any:
    """A database value as JSON: times as ISO strings, numerics as strings (exact)."""
    if value is None or isinstance(value, bool | int | float | str):
        return value
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, datetime | date | time):
        return value.isoformat()
    if isinstance(value, timedelta):
        return str(value)
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, bytes | memoryview):
        return base64.b64encode(bytes(value)).decode("ascii")
    if isinstance(value, dict):
        return {str(k): jsonable(v) for k, v in value.items()}
    if isinstance(value, Sequence):
        return [jsonable(v) for v in value]
    return str(value)


def page_bounds(page: int, page_size: int, max_size: int = 200) -> tuple[int, int]:
    """Validated ``(page, page_size)``; raises :class:`BadRequest` when out of range."""
    if page < 1:
        raise BadRequest("page starts at 1")
    if page_size < 1 or page_size > max_size:
        raise BadRequest(f"page_size must be between 1 and {max_size}")
    return page, page_size


def paged(items: list[Any], total: int, page: int, page_size: int) -> dict[str, Any]:
    return {"items": items, "total": total, "page": page, "page_size": page_size}
