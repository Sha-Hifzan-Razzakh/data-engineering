"""Quarantine tables: failing rows set aside with the rule that caught them.

``quarantine.<entity>`` holds the batch's own columns plus ``quarantine_id``, ``rule_id``,
``reason``, ``failed_rules`` (every quarantine rule the row broke), ``status``
(``open`` | ``resolved`` | ``discarded``), ``run_id``, ``quarantined_at`` and
``resolved_run_id``. New batch columns are added on later runs, never dropped.

Re-validating a run never duplicates its rows: :func:`clear_open` removes the run's ``open``
rows first, and :func:`route_to_quarantine` doesn't insert a row again that the same run already
has as ``resolved`` or ``discarded`` (matched on ``_row_hash``). ``ctl.run.rows_quarantined`` is
recomputed from the quarantine tables (:func:`refresh_rows_quarantined`), never added to.

API and file pipelines (``de_core.pipeline``) write a different layout (``_run_id``, no
``quarantine_id`` or ``failed_rules``): :func:`is_engine_layout` tells them apart.
"""

from __future__ import annotations

from typing import Any

import psycopg
from psycopg import sql

from de_core.metadata import read_columns
from de_core.validate import sql as q

QUARANTINE_COLUMNS: tuple[tuple[str, str], ...] = (
    ("quarantine_id", "bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY"),
    ("rule_id", "text NOT NULL"),
    ("reason", "text NOT NULL"),
    ("failed_rules", "text[] NOT NULL"),
    (
        "status",
        "text NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'resolved', 'discarded'))",
    ),
    ("run_id", "bigint NOT NULL"),
    ("quarantined_at", "timestamptz NOT NULL DEFAULT now()"),
    ("resolved_run_id", "bigint"),
)
QUARANTINE_NAMES = frozenset(n for n, _ in QUARANTINE_COLUMNS)
DQ_NAMES = frozenset({q.ROW_ID, q.RULES_COL, "_q_id"})


def _split(name: str) -> tuple[str, str]:
    schema, _, table = name.partition(".")
    return schema, table


def payload_columns(conn: psycopg.Connection[Any], stage: str) -> list[tuple[str, str]]:
    """The stage's batch columns (name, type) without the ``_dq_*`` bookkeeping."""
    return [
        (c.name, c.data_type)
        for c in read_columns(conn, *_split(stage))
        if c.name not in DQ_NAMES and c.name not in QUARANTINE_NAMES
    ]


def _column_names(conn: psycopg.Connection[Any], table: str) -> set[str]:
    return {c.name for c in read_columns(conn, *_split(table))}


def _exists(conn: psycopg.Connection[Any], table: str) -> bool:
    row = conn.execute("SELECT to_regclass(%s)", (table,)).fetchone()
    return row is not None and row[0] is not None


def is_engine_layout(conn: psycopg.Connection[Any], quarantine_table: str) -> bool:
    """True when the table has this module's layout (``quarantine_id``, ``failed_rules``,
    ``run_id``); False for an API pipeline's quarantine table."""
    return {"quarantine_id", "failed_rules", "run_id"} <= _column_names(conn, quarantine_table)


def clear_open(conn: psycopg.Connection[Any], quarantine_table: str, run_id: int) -> int:
    """Delete the run's ``open`` rows before it is validated again; returns how many."""
    if not _exists(conn, quarantine_table) or not is_engine_layout(conn, quarantine_table):
        return 0
    return conn.execute(
        sql.SQL("DELETE FROM {} WHERE run_id = %s AND status = 'open'").format(
            q.table_ident(quarantine_table)
        ),
        (run_id,),
    ).rowcount


def refresh_rows_quarantined(conn: psycopg.Connection[Any], run_id: int) -> int:
    """Set ``ctl.run.rows_quarantined`` to the rows the run has in its pipeline's quarantine
    tables (any status) and return it. Tables come from ``ctl.pipeline_entity``."""
    tables = conn.execute(
        "SELECT DISTINCT e.quarantine_table FROM ctl.pipeline_entity e"
        " JOIN ctl.run r ON r.pipeline_id = e.pipeline_id"
        " WHERE r.run_id = %s AND e.quarantine_table IS NOT NULL ORDER BY 1",
        (run_id,),
    ).fetchall()
    total = 0
    for (table,) in tables:
        if not _exists(conn, table):
            continue
        cols = _column_names(conn, table)
        col = "run_id" if "run_id" in cols else "_run_id" if "_run_id" in cols else None
        if col is None:
            continue
        row = conn.execute(
            sql.SQL("SELECT count(*) FROM {} WHERE {} = %s").format(
                q.table_ident(table), sql.Identifier(col)
            ),
            (run_id,),
        ).fetchone()
        total += int(row[0]) if row else 0
    conn.execute("UPDATE ctl.run SET rows_quarantined = %s WHERE run_id = %s", (total, run_id))
    return total


def ensure_quarantine(conn: psycopg.Connection[Any], quarantine_table: str, stage: str) -> None:
    """Create the quarantine table if missing and add any batch column it lacks."""
    schema, _ = _split(quarantine_table)
    t = q.table_ident(quarantine_table)
    conn.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(schema)))
    payload = payload_columns(conn, stage)
    parts = [sql.SQL("{} {}").format(sql.Identifier(n), sql.SQL(ty)) for n, ty in payload]
    parts += [
        sql.SQL("{} {}").format(sql.Identifier(n), sql.SQL(ty)) for n, ty in QUARANTINE_COLUMNS
    ]
    conn.execute(sql.SQL("CREATE TABLE IF NOT EXISTS {} ({})").format(t, sql.SQL(", ").join(parts)))
    have = {c.name for c in read_columns(conn, *_split(quarantine_table))}
    for name, type_ in payload:
        if name not in have:
            conn.execute(
                sql.SQL("ALTER TABLE {} ADD COLUMN {} {}").format(
                    t, sql.Identifier(name), sql.SQL(type_)
                )
            )
    conn.execute(
        sql.SQL("CREATE INDEX IF NOT EXISTS {} ON {} (status, rule_id)").format(
            sql.Identifier(f"{_split(quarantine_table)[1]}_status_idx"), t
        )
    )


def _reason_case(reasons: dict[str, str]) -> sql.Composable:
    first = sql.SQL("{}[1]").format(sql.Identifier(q.RULES_COL))
    if not reasons:
        return first
    whens = sql.SQL(" ").join(
        sql.SQL("WHEN {} THEN {}").format(sql.Literal(rid), sql.Literal(reason))
        for rid, reason in reasons.items()
    )
    return sql.SQL("CASE {} {} ELSE {} END").format(first, whens, first)


def route_to_quarantine(
    conn: psycopg.Connection[Any],
    *,
    stage: str,
    quarantine_table: str,
    run_id: int,
    reasons: dict[str, str],
) -> int:
    """Move every tagged stage row to the quarantine table; returns how many left the stage.

    A row the same run already has as ``resolved`` or ``discarded`` (same ``_row_hash``) leaves
    the stage but is not inserted again: a re-validation never brings it back as ``open``.
    """
    cols = [n for n, _ in payload_columns(conn, stage)]
    tagged = sql.SQL("cardinality({}) > 0").format(sql.Identifier(q.RULES_COL))
    qt = q.table_ident(quarantine_table)
    settled: sql.Composable = sql.SQL("")
    if "_row_hash" in cols:
        settled = sql.SQL(
            " AND NOT EXISTS (SELECT 1 FROM {qt} x WHERE x.run_id = %(run_id)s"
            " AND x.status IN ('resolved', 'discarded') AND x._row_hash = s._row_hash)"
        ).format(qt=qt)
    conn.execute(
        sql.SQL(
            "INSERT INTO {qt} ({cols}, rule_id, reason, failed_rules, run_id)"
            " SELECT {cols}, {rules}[1], {reason}, {rules}, %(run_id)s FROM {st} s"
            " WHERE {tagged}{settled}"
        ).format(
            qt=qt,
            cols=q.column_list(cols),
            rules=sql.Identifier(q.RULES_COL),
            reason=_reason_case(reasons),
            st=q.table_ident(stage),
            tagged=tagged,
            settled=settled,
        ),
        {"run_id": run_id},
    )
    return conn.execute(
        sql.SQL("DELETE FROM {} WHERE {}").format(q.table_ident(stage), tagged)
    ).rowcount
