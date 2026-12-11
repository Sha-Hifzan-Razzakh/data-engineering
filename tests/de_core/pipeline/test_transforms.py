"""Payload transforms compile to null-safe SQL with the right result types."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import psycopg
import pytest
from psycopg import sql
from psycopg.types.json import Jsonb

from de_core.config.models import ColumnSpec
from de_core.errors import ConfigError
from de_core.pipeline.tables import ensure_helpers
from de_core.pipeline.transforms import column_expression, normalise_type, parse_call


@pytest.mark.parametrize(
    ("given", "expected"),
    [
        ("char(2)", "character(2)"),
        ("varchar(10)", "character varying(10)"),
        ("numeric( 12, 2 )", "numeric(12,2)"),
        ("int", "integer"),
        ("timestamptz", "timestamp with time zone"),
        ("text[]", "text[]"),
        ("BIGINT", "bigint"),
    ],
)
def test_normalise_type_matches_format_type(given: str, expected: str) -> None:
    assert normalise_type(given) == expected


def test_parse_call() -> None:
    assert parse_call("split_list(;)") == ("split_list", [";"])
    assert parse_call("parse_date") == ("parse_date", [])
    with pytest.raises(ConfigError):
        parse_call("bad call")


def test_unknown_transform_is_a_config_error() -> None:
    col = ColumnSpec(source="x", target="x", type="text", transform="nope")
    with pytest.raises(ConfigError, match="unknown transform 'nope'"):
        column_expression(col)


def test_list_transform_needs_array_type() -> None:
    col = ColumnSpec(source="x", target="x", type="text", transform="split_list")
    with pytest.raises(ConfigError, match="needs an array type"):
        column_expression(col)


@pytest.fixture
def conn(pg_dsn: str) -> Iterator[psycopg.Connection]:
    with psycopg.connect(pg_dsn, autocommit=True) as c:
        ensure_helpers(c)
        yield c


def _eval(conn: psycopg.Connection, payload: dict[str, Any], **spec: Any) -> Any:
    col = ColumnSpec(source="f", target="v", **spec)
    stmt = sql.SQL("SELECT {} FROM (SELECT %s::jsonb AS payload) AS b").format(
        column_expression(col)
    )
    row = conn.execute(stmt, (Jsonb(payload),)).fetchone()
    assert row is not None
    return row[0]


@pytest.mark.db
def test_values_cast_or_become_null(conn: psycopg.Connection) -> None:
    from datetime import date

    assert _eval(conn, {"f": "2024-11-03T00:00:00-05:00"}, type="date", transform="parse_date") == (
        date(2024, 11, 3)
    )
    assert _eval(conn, {"f": "11/03/2024"}, type="date", transform="parse_date") == date(
        2024, 11, 3
    )
    assert _eval(conn, {"f": "2024-02-30"}, type="date", transform="parse_date") is None
    assert _eval(conn, {"f": "Yes"}, type="boolean", transform="yes_no") is True
    assert _eval(conn, {"f": "N/A"}, type="boolean", transform="yes_no") is None
    assert _eval(conn, {"f": "  "}, type="boolean", transform="not_blank") is False
    assert _eval(conn, {"f": "a, b,,c"}, type="text[]", transform="split_list") == ["a", "b", "c"]
    assert _eval(conn, {"f": ["x", " y "]}, type="text[]", transform="split_list") == ["x", "y"]
    assert _eval(conn, {"f": None}, type="text[]", transform="split_list") is None
    assert _eval(conn, {"f": "12x"}, type="bigint") is None
    assert _eval(conn, {"f": "1,234.50"}, type="numeric(12,2)") == pytest.approx(1234.5)
    assert _eval(conn, {"f": "tx"}, type="char(2)", transform="upper") == "TX"
    assert _eval(conn, {}, type="text", transform="blank_to_null", default="none") == "none"
    assert _eval(conn, {"f": ""}, type="text") is None
