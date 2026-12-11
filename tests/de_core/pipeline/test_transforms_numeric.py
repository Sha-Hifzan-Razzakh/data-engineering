"""Transforms added for FDIC: compact dates, scaling, regex flags and multi-field keys."""

from __future__ import annotations

import hashlib
from collections.abc import Iterator
from datetime import date
from decimal import Decimal
from typing import Any

import psycopg
import pytest
from psycopg import sql
from psycopg.types.json import Jsonb

from de_core.config.models import ColumnSpec
from de_core.errors import ConfigError
from de_core.pipeline.tables import ensure_helpers
from de_core.pipeline.transforms import column_expression


def test_scale_needs_a_numeric_factor() -> None:
    with pytest.raises(ConfigError, match="numeric factor"):
        column_expression(ColumnSpec(source="x", target="x", type="numeric", transform="scale(a)"))
    with pytest.raises(ConfigError, match="numeric factor"):
        column_expression(ColumnSpec(source="x", target="x", type="numeric", transform="scale"))


def test_parse_date_rejects_unknown_formats() -> None:
    col = ColumnSpec(source="x", target="x", type="date", transform="parse_date(DD.MM.YY)")
    with pytest.raises(ConfigError, match="not one of"):
        column_expression(col)


def test_matches_needs_a_valid_regex() -> None:
    col = ColumnSpec(source="x", target="x", type="boolean", transform="matches([)")
    with pytest.raises(ConfigError, match="invalid"):
        column_expression(col)


def test_several_sources_need_a_multi_field_transform() -> None:
    col = ColumnSpec(source=["a", "b"], target="x", type="text", transform="blank_to_null")
    with pytest.raises(ConfigError, match="exactly one source field"):
        column_expression(col)


@pytest.fixture
def conn(pg_dsn: str) -> Iterator[psycopg.Connection]:
    with psycopg.connect(pg_dsn, autocommit=True) as c:
        ensure_helpers(c)
        yield c


def _eval(conn: psycopg.Connection, payload: dict[str, Any], **spec: Any) -> Any:
    spec.setdefault("source", "f")
    col = ColumnSpec(target="v", **spec)
    stmt = sql.SQL("SELECT {} FROM (SELECT %s::jsonb AS payload) AS b").format(
        column_expression(col)
    )
    row = conn.execute(stmt, (Jsonb(payload),)).fetchone()
    assert row is not None
    return row[0]


@pytest.mark.db
def test_compact_dates(conn: psycopg.Connection) -> None:
    fmt = "parse_date(YYYYMMDD)"
    assert _eval(conn, {"f": "20240331"}, type="date", transform=fmt) == date(2024, 3, 31)
    assert _eval(conn, {"f": 20240630}, type="date", transform=fmt) == date(2024, 6, 30)
    assert _eval(conn, {"f": "20240231"}, type="date", transform=fmt) is None  # no Feb 31
    assert _eval(conn, {"f": "2024033"}, type="date", transform=fmt) is None  # wrong shape
    assert _eval(conn, {"f": ""}, type="date", transform=fmt) is None


@pytest.mark.db
def test_scale(conn: psycopg.Connection) -> None:
    t = "scale(1000)"
    assert _eval(conn, {"f": 500000}, type="numeric(18,0)", transform=t) == Decimal(500_000_000)
    assert _eval(conn, {"f": "-300"}, type="numeric(18,0)", transform=t) == Decimal(-300_000)
    assert _eval(conn, {"f": "12.5"}, type="numeric(18,2)", transform="scale(0.5)") == Decimal(
        "6.25"
    )
    assert _eval(conn, {"f": "n/a"}, type="numeric(18,0)", transform=t) is None
    assert _eval(conn, {}, type="numeric(18,0)", transform=t) is None


@pytest.mark.db
def test_matches(conn: psycopg.Connection) -> None:
    t = "matches(merg)"
    assert _eval(conn, {"f": "Merger - Without Assistance"}, type="boolean", transform=t) is True
    assert _eval(conn, {"f": "Change in Name"}, type="boolean", transform=t) is False
    assert _eval(conn, {}, type="boolean", transform=t) is False


@pytest.mark.db
def test_sha256_is_deterministic_and_matches_python(conn: psycopg.Connection) -> None:
    payload = {"a": 1002, "b": "223", "c": None, "d": " 2024-06-20 "}
    got = _eval(conn, payload, source=["a", "b", "c", "d"], type="char(64)", transform="sha256")
    expected = hashlib.sha256(b"1002|223||2024-06-20").hexdigest()
    assert got == expected
    other = _eval(
        conn,
        {**payload, "b": "224"},
        source=["a", "b", "c", "d"],
        type="char(64)",
        transform="sha256",
    )
    assert other != got


@pytest.mark.db
def test_first_present(conn: psycopg.Connection) -> None:
    spec = {"source": ["a", "b"], "type": "integer", "transform": "first_present"}
    assert _eval(conn, {"a": 1001, "b": 9}, **spec) == 1001
    assert _eval(conn, {"a": "", "b": 1003}, **spec) == 1003
    assert _eval(conn, {"b": "1003"}, **spec) == 1003
    assert _eval(conn, {}, **spec) is None
