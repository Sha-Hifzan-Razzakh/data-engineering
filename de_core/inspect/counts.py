"""Row counts for layer tables: exact under 100,000 rows, else the planner's estimate.

The estimate is ``pg_class.reltuples`` summed over the table and its partitions (gold facts are
partitioned). A table that was never analysed has no estimate (``reltuples`` -1) and is
counted exactly.
"""

from __future__ import annotations

from typing import Any, TypedDict

import psycopg
from psycopg import sql

from de_core.inspect.db import qualified, scalar, table_exists

EXACT_LIMIT = 100_000


class RowCount(TypedDict):
    rows: int | None
    estimated: bool


def use_estimate(reltuples: float | None) -> bool:
    """True when the planner estimate says the table has more than 100,000 rows."""
    return reltuples is not None and reltuples > EXACT_LIMIT


def estimate(conn: psycopg.Connection[Any], table: str) -> float | None:
    """Summed ``reltuples`` of the table and its partitions; None if never analysed."""
    value = scalar(
        conn,
        "SELECT sum(c.reltuples) FILTER (WHERE c.reltuples >= 0)"
        " FROM pg_partition_tree(to_regclass(%s)) t JOIN pg_class c ON c.oid = t.relid"
        " WHERE c.relkind IN ('r', 'p')",
        (table,),
    )
    return None if value is None else float(value)


def row_count(conn: psycopg.Connection[Any], table: str | None) -> RowCount:
    """``{"rows", "estimated"}``; ``rows`` is None when the table does not exist."""
    if not table or not table_exists(conn, table):
        return {"rows": None, "estimated": False}
    est = estimate(conn, table)
    if use_estimate(est):
        assert est is not None
        return {"rows": int(est), "estimated": True}
    exact = scalar(conn, sql.SQL("SELECT count(*) FROM {}").format(qualified(table)))
    return {"rows": int(exact), "estimated": False}
