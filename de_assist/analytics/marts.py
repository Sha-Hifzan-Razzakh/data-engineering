"""Reading and writing the ``analytics.*`` marts and their ``assist.recipe_run`` rows (SPEC 5.3).

Marts are append-only: a run inserts its rows once, tagged with the standard columns, and is
never updated. "Latest" is the newest succeeded run of the recipe (optionally for one params
hash). Functions take an open psycopg connection; the caller owns the transaction.

Values read back are JSON-safe and match what a fresh run returns: numerics as ``float`` (the
recipes round before storing, so nothing is lost), dates and timestamps as ISO strings
(timestamps in UTC).
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

import psycopg
from psycopg import sql
from psycopg.rows import dict_row

from de_assist.analytics.recipe import get
from de_assist.types import RecipeSpec, Row
from de_core.inspect.db import jsonable, qualified, table_columns

STANDARD_COLUMNS = (
    "recipe_run_id",
    "analysed_at",
    "data_as_of",
    "business_as_of",
    "recipe_version",
    "params_hash",
)

RUN_COLUMNS = (
    "recipe_run_id",
    "recipe",
    "version",
    "params",
    "params_hash",
    "fingerprint",
    "status",
    "triggered_by",
    "analysis_id",
    "started_at",
    "ended_at",
    "analysed_at",
    "data_as_of",
    "business_as_of",
    "run_ids",
    "inputs",
    "rows_written",
    "error",
)


@dataclass(frozen=True)
class MartPage:
    """One page of the rows of one recipe run."""

    recipe: str
    mart: str
    recipe_run_id: int | None
    """``None`` when the recipe has no succeeded run yet."""
    columns: tuple[str, ...]
    """The recipe's columns (the standard ones are the same on every row: see the run)."""
    rows: tuple[Row, ...]
    total: int


def mart_value(value: Any) -> Any:
    """A mart cell as JSON: numerics as float, dates as ISO, timestamps as ISO in UTC."""
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, datetime):
        return (value.astimezone(UTC) if value.tzinfo else value).isoformat()
    if isinstance(value, date):
        return value.isoformat()
    return jsonable(value)


def _spec(recipe: str | RecipeSpec) -> RecipeSpec:
    return recipe if isinstance(recipe, RecipeSpec) else get(recipe).spec


def insert_rows(
    conn: psycopg.Connection[Any],
    recipe: str | RecipeSpec,
    rows: Sequence[Mapping[str, Any]],
    *,
    recipe_run_id: int,
    analysed_at: datetime,
    data_as_of: datetime | None,
    business_as_of: datetime | None,
    params_hash: str,
) -> int:
    """Append one run's rows to the recipe's mart; returns the number written."""
    spec = _spec(recipe)
    if not rows:
        return 0
    cols = (*STANDARD_COLUMNS, *spec.columns)
    stmt = sql.SQL("INSERT INTO {} ({}) VALUES ({})").format(
        qualified(spec.mart),
        sql.SQL(", ").join(sql.Identifier(c) for c in cols),
        sql.SQL(", ").join(sql.Placeholder() for _ in cols),
    )
    standard = (recipe_run_id, analysed_at, data_as_of, business_as_of, spec.version, params_hash)
    with conn.cursor() as cur:
        cur.executemany(stmt, [(*standard, *(r[c] for c in spec.columns)) for r in rows])
    return len(rows)


def _run_select() -> sql.Composed:
    return sql.SQL("SELECT {} FROM assist.recipe_run").format(
        sql.SQL(", ").join(sql.Identifier(c) for c in RUN_COLUMNS)
    )


def get_run(conn: psycopg.Connection[Any], recipe_run_id: int) -> dict[str, Any] | None:
    with conn.cursor(row_factory=dict_row) as cur:
        return cur.execute(
            _run_select() + sql.SQL(" WHERE recipe_run_id = %s"), (recipe_run_id,)
        ).fetchone()


def latest_run(
    conn: psycopg.Connection[Any], recipe: str, params_hash: str | None = None
) -> dict[str, Any] | None:
    """The newest succeeded run of ``recipe`` (for ``params_hash`` when given), or ``None``."""
    q = _run_select() + sql.SQL(
        " WHERE recipe = %(recipe)s AND status = 'succeeded'"
        " AND (%(hash)s::text IS NULL OR params_hash = %(hash)s)"
        " ORDER BY started_at DESC, recipe_run_id DESC LIMIT 1"
    )
    with conn.cursor(row_factory=dict_row) as cur:
        return cur.execute(q, {"recipe": recipe, "hash": params_hash}).fetchone()


def succeeded_with_fingerprint(
    conn: psycopg.Connection[Any], recipe: str, fingerprint: str
) -> dict[str, Any] | None:
    """The newest succeeded run with this fingerprint: the result a new run would reproduce."""
    q = _run_select() + sql.SQL(
        " WHERE fingerprint = %s AND recipe = %s AND status = 'succeeded'"
        " ORDER BY started_at DESC, recipe_run_id DESC LIMIT 1"
    )
    with conn.cursor(row_factory=dict_row) as cur:
        return cur.execute(q, (fingerprint, recipe)).fetchone()


def recipe_runs(
    conn: psycopg.Connection[Any], recipe: str, *, limit: int = 50, offset: int = 0
) -> list[dict[str, Any]]:
    """Runs of ``recipe`` in every status, newest first."""
    q = _run_select() + sql.SQL(
        " WHERE recipe = %s ORDER BY started_at DESC, recipe_run_id DESC LIMIT %s OFFSET %s"
    )
    with conn.cursor(row_factory=dict_row) as cur:
        return cur.execute(q, (recipe, limit, offset)).fetchall()


def mart_rows(
    conn: psycopg.Connection[Any],
    recipe: str,
    recipe_run_id: int | None = None,
    *,
    limit: int = 500,
    offset: int = 0,
) -> MartPage:
    """Rows of one run (default: the newest succeeded run, any params), ordered by the key."""
    spec = get(recipe).spec
    if recipe_run_id is None:
        latest = latest_run(conn, recipe)
        if latest is None:
            return MartPage(recipe, spec.mart, None, spec.columns, (), 0)
        recipe_run_id = int(latest["recipe_run_id"])
    table = qualified(spec.mart)
    total = conn.execute(
        sql.SQL("SELECT count(*) FROM {} WHERE recipe_run_id = %s").format(table),
        (recipe_run_id,),
    ).fetchone()
    found = conn.execute(
        sql.SQL("SELECT {} FROM {} WHERE recipe_run_id = %s ORDER BY {} LIMIT %s OFFSET %s").format(
            sql.SQL(", ").join(sql.Identifier(c) for c in spec.columns),
            table,
            sql.SQL(", ").join(sql.Identifier(c) for c in spec.key),
        ),
        (recipe_run_id, limit, offset),
    ).fetchall()
    rows = tuple(tuple(mart_value(v) for v in r) for r in found)
    return MartPage(
        recipe, spec.mart, recipe_run_id, spec.columns, rows, int(total[0]) if total else 0
    )


def mart_columns(conn: psycopg.Connection[Any], recipe: str | RecipeSpec) -> list[tuple[str, str]]:
    """``(column, type)`` of the recipe's mart table as the database has it, in table order."""
    return table_columns(conn, _spec(recipe).mart)


def recipe_columns(conn: psycopg.Connection[Any], recipe: str | RecipeSpec) -> tuple[str, ...]:
    """The mart's columns after the standard ones (what the recipe must declare)."""
    names = tuple(c for c, _ in mart_columns(conn, recipe))
    if names[: len(STANDARD_COLUMNS)] != STANDARD_COLUMNS:
        raise ValueError(f"{_spec(recipe).mart}: standard columns missing or out of order")
    return names[len(STANDARD_COLUMNS) :]
