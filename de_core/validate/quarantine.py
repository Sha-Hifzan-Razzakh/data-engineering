"""Quarantine tables: failing rows set aside with the rule that caught them.

``quarantine.<entity>`` holds the batch's own columns plus ``quarantine_id``, ``rule_id``,
``reason``, ``failed_rules`` (every quarantine rule the row broke), ``status``
(``open`` | ``resolved`` | ``discarded``), ``run_id``, ``quarantined_at`` and
``resolved_run_id``. New batch columns are added on later runs, never dropped.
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
    """Move every tagged stage row to the quarantine table; returns how many moved."""
    cols = [n for n, _ in payload_columns(conn, stage)]
    tagged = sql.SQL("cardinality({}) > 0").format(sql.Identifier(q.RULES_COL))
    moved = conn.execute(
        sql.SQL(
            "INSERT INTO {qt} ({cols}, rule_id, reason, failed_rules, run_id)"
            " SELECT {cols}, {rules}[1], {reason}, {rules}, %s FROM {st} WHERE {tagged}"
        ).format(
            qt=q.table_ident(quarantine_table),
            cols=q.column_list(cols),
            rules=sql.Identifier(q.RULES_COL),
            reason=_reason_case(reasons),
            st=q.table_ident(stage),
            tagged=tagged,
        ),
        (run_id,),
    ).rowcount
    conn.execute(sql.SQL("DELETE FROM {} WHERE {}").format(q.table_ident(stage), tagged))
    return moved
