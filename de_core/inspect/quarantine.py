"""Quarantine: rows set aside by the quality rules, across every entity's quarantine table.

Counts by rule use each row's ``rule_id`` (the first rule it broke), so per-rule counts add
up to the row total; ``failed_rules`` lists every rule the row broke. Tables that were never
created (nothing quarantined yet) are skipped.

Two layouts exist. Engine (P1) tables carry ``quarantine_id``, ``failed_rules``, ``run_id``
and ``quarantined_at``; API pipeline (P2) tables carry ``_run_id`` and ``_ingested_at``
instead and have no id or rule list. :func:`layout` maps either onto the same fields:
``quarantine_id`` is ``null`` and ``failed_rules`` is ``[rule_id]`` for the second kind.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import psycopg
from psycopg import sql

from de_core.inspect.db import (
    fetch_all,
    iso,
    jsonable,
    page_bounds,
    paged,
    qualified,
    table_columns,
    table_exists,
)
from de_core.inspect.errors import BadRequest
from de_core.inspect.pii import mask_rows, pii_columns

QSTATUSES = ("open", "resolved", "discarded")


@dataclass(frozen=True)
class QLayout:
    """Where a quarantine table keeps the run, the time, the id and the rule list."""

    run: str
    at: str
    has_id: bool
    has_failed_rules: bool

    @property
    def run_col(self) -> sql.Identifier:
        return sql.Identifier(self.run)

    @property
    def at_col(self) -> sql.Identifier:
        return sql.Identifier(self.at)

    @property
    def id_expr(self) -> sql.Composable:
        return sql.Identifier("quarantine_id") if self.has_id else sql.SQL("NULL::bigint")

    @property
    def rules_expr(self) -> sql.Composable:
        if self.has_failed_rules:
            return sql.Identifier("failed_rules")
        return sql.SQL("ARRAY[rule_id]")


def layout(conn: psycopg.Connection[Any], table: str) -> QLayout:
    cols = {c for c, _ in table_columns(conn, table)}
    return QLayout(
        run="run_id" if "run_id" in cols else "_run_id",
        at="quarantined_at" if "quarantined_at" in cols else "_ingested_at",
        has_id="quarantine_id" in cols,
        has_failed_rules="failed_rules" in cols,
    )


@dataclass(frozen=True)
class QTable:
    pipeline_id: str
    entity: str
    table: str
    primary_key: list[str]


def quarantine_tables(
    conn: psycopg.Connection[Any], pipeline_id: str | None = None, entity: str | None = None
) -> list[QTable]:
    """Existing quarantine tables of the configured entities."""
    rows = conn.execute(
        "SELECT pipeline_id, entity, quarantine_table, primary_key FROM ctl.pipeline_entity"
        " WHERE quarantine_table IS NOT NULL AND to_regclass(quarantine_table) IS NOT NULL"
        " AND (%(pid)s::text IS NULL OR pipeline_id = %(pid)s)"
        " AND (%(ent)s::text IS NULL OR entity = %(ent)s)"
        " ORDER BY pipeline_id, entity",
        {"pid": pipeline_id, "ent": entity},
    ).fetchall()
    return [QTable(r[0], r[1], r[2], list(r[3] or [])) for r in rows]


def status_counts(conn: psycopg.Connection[Any], table: str | None) -> dict[str, int] | None:
    """``{"open", "resolved", "discarded"}`` for one table; None if it does not exist."""
    if not table_exists(conn, table):
        return None
    assert table is not None
    row = conn.execute(
        sql.SQL(
            "SELECT count(*) FILTER (WHERE status = 'open'),"
            " count(*) FILTER (WHERE status = 'resolved'),"
            " count(*) FILTER (WHERE status = 'discarded') FROM {}"
        ).format(qualified(table))
    ).fetchone()
    assert row is not None
    return {"open": int(row[0]), "resolved": int(row[1]), "discarded": int(row[2])}


def open_counts(conn: psycopg.Connection[Any]) -> dict[tuple[str, str], int]:
    """Open rows per ``(pipeline_id, entity)``, for entities whose table exists."""
    out = {}
    for t in quarantine_tables(conn):
        counts = status_counts(conn, t.table)
        if counts is not None:
            out[(t.pipeline_id, t.entity)] = counts["open"]
    return out


def by_rule(conn: psycopg.Connection[Any], table: str) -> list[dict[str, Any]]:
    rows = fetch_all(
        conn,
        sql.SQL(
            "SELECT rule_id, count(*) FILTER (WHERE status = 'open') AS open,"
            " count(*) FILTER (WHERE status = 'resolved') AS resolved,"
            " count(*) FILTER (WHERE status = 'discarded') AS discarded,"
            " min({at}) FILTER (WHERE status = 'open') AS oldest_open_at"
            " FROM {t} GROUP BY rule_id ORDER BY rule_id"
        ).format(at=layout(conn, table).at_col, t=qualified(table)),
    )
    return [{**r, "oldest_open_at": iso(r["oldest_open_at"])} for r in rows]


def quarantine_summary(
    conn: psycopg.Connection[Any], pipeline_id: str | None = None, entity: str | None = None
) -> dict[str, Any]:
    """``GET /quarantine/summary``."""
    out: list[dict[str, Any]] = []
    for t in quarantine_tables(conn, pipeline_id, entity):
        out.extend(
            {"pipeline_id": t.pipeline_id, "entity": t.entity, **r} for r in by_rule(conn, t.table)
        )
    return {"by_rule": out}


def _select(t: QTable, have: set[str], lay: QLayout) -> sql.Composed:
    keys = [k for k in t.primary_key if k in have]
    key = (
        sql.SQL("jsonb_build_object({})").format(
            sql.SQL(", ").join(
                sql.SQL("{}, {}").format(sql.Literal(k), sql.Identifier(k)) for k in keys
            )
        )
        if keys
        else sql.SQL("'{}'::jsonb")
    )
    return sql.SQL(
        "SELECT {pid} AS pipeline_id, {ent} AS entity, {tbl} AS table_name,"
        " {qid} AS quarantine_id, rule_id, {rules} AS failed_rules, status, {run} AS run_id,"
        " {at} AS quarantined_at, resolved_run_id, reason, {key} AS key FROM {t}"
        " WHERE (%(rule_id)s::text IS NULL OR rule_id = %(rule_id)s)"
        " AND (%(status)s::text IS NULL OR status = %(status)s)"
    ).format(
        pid=sql.Literal(t.pipeline_id),
        ent=sql.Literal(t.entity),
        tbl=sql.Literal(t.table),
        qid=lay.id_expr,
        rules=lay.rules_expr,
        run=lay.run_col,
        at=lay.at_col,
        key=key,
        t=qualified(t.table),
    )


def list_quarantine(
    conn: psycopg.Connection[Any],
    *,
    pipeline_id: str | None = None,
    entity: str | None = None,
    rule_id: str | None = None,
    status: str = "all",
    page: int = 1,
    page_size: int = 50,
    show_pii: bool = False,
) -> dict[str, Any]:
    """``GET /quarantine``: paged, newest first."""
    if status not in (*QSTATUSES, "all"):
        raise BadRequest("status must be open, resolved, discarded or all")
    page, page_size = page_bounds(page, page_size)
    tables = quarantine_tables(conn, pipeline_id, entity)
    result = paged([], 0, page, page_size)
    result["pii_masked"] = not show_pii
    if not tables:
        return result
    params = {"rule_id": rule_id, "status": None if status == "all" else status}
    union = sql.SQL(" UNION ALL ").join(
        _select(t, {c for c, _ in table_columns(conn, t.table)}, layout(conn, t.table))
        for t in tables
    )
    total = conn.execute(sql.SQL("SELECT count(*) FROM ({}) q").format(union), params).fetchone()
    rows = fetch_all(
        conn,
        sql.SQL(
            "SELECT * FROM ({}) q"
            " ORDER BY quarantined_at DESC, table_name, quarantine_id DESC NULLS LAST"
            " LIMIT %(limit)s OFFSET %(offset)s"
        ).format(union),
        params | {"limit": page_size, "offset": (page - 1) * page_size},
    )
    pii: dict[tuple[str, str], set[str]] = {}
    items = []
    for r in rows:
        k = (r["pipeline_id"], r["entity"])
        if k not in pii:
            pii[k] = pii_columns(conn, *k, "quarantine")
        items.append(
            {
                "pipeline_id": r["pipeline_id"],
                "entity": r["entity"],
                "table": r["table_name"],
                "quarantine_id": r["quarantine_id"],
                "rule_id": r["rule_id"],
                "failed_rules": list(r["failed_rules"] or []),
                "status": r["status"],
                "run_id": r["run_id"],
                "quarantined_at": iso(r["quarantined_at"]),
                "resolved_run_id": r["resolved_run_id"],
                "key": mask_rows([jsonable(r["key"])], pii[k], show_pii=show_pii)[0],
                "reason": r["reason"],
            }
        )
    result["items"] = items
    result["total"] = int(total[0]) if total else 0
    return result
