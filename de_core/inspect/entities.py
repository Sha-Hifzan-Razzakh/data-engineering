"""The entity page: column map, rules, layers, watermark history, observation trends and
quarantine by rule."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import psycopg
from psycopg import sql

from de_core.inspect.db import fetch_all, iso, num, qualified, scalar, table_exists
from de_core.inspect.errors import NotFound
from de_core.inspect.pipelines import entity_meta, entity_row, rules
from de_core.inspect.quarantine import by_rule, layout, status_counts
from de_core.inspect.runs import require_pipeline

#: Points per observation metric on the entity page (latest runs).
OBSERVATION_POINTS = 50
WATERMARK_HISTORY = 50


def _newest_column(conn: psycopg.Connection[Any], layer: str, table: str) -> str:
    """The column that dates a layer's newest row."""
    return layout(conn, table).at if layer == "quarantine" else "_ingested_at"


def _columns(conn: psycopg.Connection[Any], pipeline_id: str, entity: str) -> list[dict[str, Any]]:
    rows = fetch_all(
        conn,
        "SELECT ordinal, source_columns, target_column, target_type, transform, default_value,"
        ' is_pii, "references", on_missing, rule_ids FROM ctl.column_map'
        " WHERE pipeline_id = %s AND entity = %s ORDER BY ordinal",
        (pipeline_id, entity),
    )
    return [
        {**r, "source_columns": list(r["source_columns"]), "rule_ids": list(r["rule_ids"])}
        for r in rows
    ]


def _newest(conn: psycopg.Connection[Any], table: str, column: str) -> str | None:
    have = scalar(
        conn,
        "SELECT 1 FROM pg_attribute WHERE attrelid = to_regclass(%s) AND attname = %s"
        " AND NOT attisdropped",
        (table, column),
    )
    if have is None:
        return None
    value = scalar(
        conn, sql.SQL("SELECT max({}) FROM {}").format(sql.Identifier(column), qualified(table))
    )
    return iso(value)


def _layers(conn: psycopg.Connection[Any], row: dict[str, Any], e: dict[str, Any]) -> list[Any]:
    out = []
    for layer, table in (
        ("bronze", e["bronze"]),
        ("silver", e["silver"]),
        ("quarantine", e["quarantine_table"]),
    ):
        if table is None:
            continue
        exists = table_exists(conn, table)
        count: int | None
        estimated = False
        if layer == "bronze":
            count, estimated = row["rows"]["bronze"], row["rows"]["estimated"]
        elif layer == "silver":
            count, estimated = row["rows"]["silver"], row["rows"]["estimated"]
        else:
            q = status_counts(conn, table)
            count = None if q is None else sum(q.values())
        out.append(
            {
                "layer": layer,
                "table": table,
                "rows": count,
                "estimated": estimated,
                "last_ingested_at": _newest(conn, table, _newest_column(conn, layer, table))
                if exists
                else None,
            }
        )
    return out


def _watermark_history(
    conn: psycopg.Connection[Any], pipeline_id: str, entity: str
) -> list[dict[str, Any]]:
    """Successful incremental runs that recorded a window high for the entity, newest last."""
    rows = fetch_all(
        conn,
        "SELECT run_id, params -> 'windows' ->> %(ent)s AS high, ended_at FROM ctl.run"
        " WHERE pipeline_id = %(pid)s AND status = 'succeeded'"
        " AND params ->> 'mode' = 'incremental' AND params -> 'windows' ->> %(ent)s IS NOT NULL"
        " ORDER BY run_id DESC LIMIT %(n)s",
        {"pid": pipeline_id, "ent": entity, "n": WATERMARK_HISTORY + 1},
    )
    rows.reverse()
    out = []
    prev = None
    for r in rows:
        out.append(
            {"run_id": r["run_id"], "from": prev, "to": r["high"], "ended_at": iso(r["ended_at"])}
        )
        prev = r["high"]
    return out[-WATERMARK_HISTORY:]


def _observations(
    conn: psycopg.Connection[Any], pipeline_id: str, entity: str
) -> list[dict[str, Any]]:
    rows = fetch_all(
        conn,
        "SELECT * FROM (SELECT o.metric, o.run_id, o.observed_at, o.value, o.expected_low,"
        "   o.expected_high, o.breached,"
        "   row_number() OVER (PARTITION BY o.metric ORDER BY o.run_id DESC) AS n"
        "  FROM ctl.observation o JOIN ctl.run r USING (run_id)"
        "  WHERE r.pipeline_id = %s AND o.entity = %s) x"
        " WHERE n <= %s ORDER BY metric, run_id",
        (pipeline_id, entity, OBSERVATION_POINTS),
    )
    metrics: dict[str, list[dict[str, Any]]] = {}
    for r in rows:
        metrics.setdefault(r["metric"], []).append(
            {
                "run_id": r["run_id"],
                "observed_at": iso(r["observed_at"]),
                "value": num(r["value"]),
                "low": num(r["expected_low"]),
                "high": num(r["expected_high"]),
                "breached": r["breached"],
            }
        )
    return [{"metric": m, "points": p} for m, p in metrics.items()]


def entity_detail(
    conn: psycopg.Connection[Any], repo_root: Path, pipeline_id: str, entity: str
) -> dict[str, Any]:
    """``GET /pipelines/{pipeline_id}/entities/{entity}``."""
    require_pipeline(conn, pipeline_id)
    meta = next((e for e in entity_meta(conn, pipeline_id) if e["entity"] == entity), None)
    if meta is None:
        raise NotFound(f"entity {entity!r} of pipeline {pipeline_id!r} not found")
    row = entity_row(conn, meta)
    qt = meta["quarantine_table"]
    counts = status_counts(conn, qt)
    return {
        "entity": row,
        "columns": _columns(conn, pipeline_id, entity),
        "rules": rules(conn, pipeline_id, entity),
        "layers": _layers(conn, row, meta),
        "watermark_history": _watermark_history(conn, pipeline_id, entity),
        "observations": _observations(conn, pipeline_id, entity),
        "quarantine": {
            "open": None if counts is None else counts["open"],
            "resolved": None if counts is None else counts["resolved"],
            "discarded": None if counts is None else counts["discarded"],
            "by_rule": [] if counts is None else by_rule(conn, qt),
        },
    }
