"""Pipelines: the pipeline list and the pipeline page (config, entities, rules, gold).

``tags`` and ``observability`` come from the pipeline YAML (``null`` when no file under
``specs/`` has the pipeline's id). Counts over the last 7 days are sums over the runs that
started in that period (``0`` when none ran).
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import psycopg
from psycopg import sql

from de_core.inspect import freshness as fresh
from de_core.inspect.configs import pipeline_file, pipeline_files
from de_core.inspect.counts import row_count
from de_core.inspect.db import Row, duration_ms, fetch_all, fetch_one, iso, qualified
from de_core.inspect.errors import NotFound
from de_core.inspect.quarantine import layout, open_counts, quarantine_tables, status_counts
from de_core.inspect.schedules import schedule_for

DAYS = 7


def gold_tables(pipeline_id: str) -> list[str]:
    """Gold tables the pipeline writes, when known (P1 only)."""
    if pipeline_id != "e1_p1_core_banking":
        return []
    try:
        from e1.p1.gold_dims import DIM_TABLES
        from e1.p1.gold_facts import FACT_TABLES
    except ImportError:  # pragma: no cover - epic code not installed
        return []
    return [*DIM_TABLES, *FACT_TABLES]


def _pipeline_rows(conn: psycopg.Connection[Any], pipeline_id: str | None = None) -> list[Row]:
    return fetch_all(
        conn,
        "SELECT p.pipeline_id, p.version, p.owner, p.description, p.enabled, p.config_hash,"
        " p.applied_at,"
        " (SELECT count(*) FROM ctl.pipeline_entity e WHERE e.pipeline_id = p.pipeline_id)"
        "   AS entities"
        " FROM ctl.pipeline p WHERE %(pid)s::text IS NULL OR p.pipeline_id = %(pid)s"
        " ORDER BY p.pipeline_id",
        {"pid": pipeline_id},
    )


def _last_runs(conn: psycopg.Connection[Any]) -> dict[str, dict[str, Any]]:
    rows = fetch_all(
        conn,
        "SELECT DISTINCT ON (pipeline_id) pipeline_id, run_id, status, return_code, started_at,"
        " ended_at FROM ctl.run ORDER BY pipeline_id, run_id DESC",
    )
    return {
        r["pipeline_id"]: {
            "run_id": r["run_id"],
            "status": r["status"],
            "return_code": r["return_code"],
            "started_at": iso(r["started_at"]),
            "ended_at": iso(r["ended_at"]),
            "duration_ms": duration_ms(r["started_at"], r["ended_at"]),
        }
        for r in rows
    }


def _period_stats(conn: psycopg.Connection[Any], since: datetime) -> dict[str, Row]:
    rows = fetch_all(
        conn,
        "SELECT pipeline_id,"
        " count(*) FILTER (WHERE status = 'succeeded') AS succeeded,"
        " count(*) FILTER (WHERE status = 'failed') AS failed,"
        " count(*) FILTER (WHERE status = 'skipped') AS skipped,"
        " count(*) FILTER (WHERE status = 'running') AS running,"
        " COALESCE(sum(rows_written), 0) AS rows_written,"
        " COALESCE(sum(rows_quarantined), 0) AS rows_quarantined"
        " FROM ctl.run WHERE started_at >= %s GROUP BY pipeline_id",
        (since,),
    )
    return {r["pipeline_id"]: r for r in rows}


def _pipeline_row(
    p: Row,
    *,
    repo_root: Path,
    last: dict[str, dict[str, Any]],
    stats: dict[str, Row],
    open_q: dict[tuple[str, str], int],
    freshness_rows: list[dict[str, Any]],
) -> dict[str, Any]:
    pid = p["pipeline_id"]
    pf = pipeline_file(repo_root, pid)
    s = stats.get(pid)
    opens = [n for (qp, _), n in open_q.items() if qp == pid]
    return {
        "pipeline_id": pid,
        "version": p["version"],
        "owner": p["owner"],
        "description": p["description"],
        "enabled": p["enabled"],
        "config_hash": p["config_hash"].strip(),
        "applied_at": iso(p["applied_at"]),
        "entities": p["entities"],
        "tags": pf.tags if pf is not None else None,
        "last_run": last.get(pid),
        "runs_7d": {
            k: int(s[k]) if s else 0 for k in ("succeeded", "failed", "skipped", "running")
        },
        "rows_written_7d": int(s["rows_written"]) if s else 0,
        "rows_quarantined_7d": int(s["rows_quarantined"]) if s else 0,
        "open_quarantine": sum(opens) if opens else None,
        "stale_entities": fresh.stale_count(freshness_rows, pid),
        "schedule": schedule_for(repo_root, pid),
    }


def _rows_for(
    conn: psycopg.Connection[Any], repo_root: Path, pipeline_id: str | None = None
) -> list[dict[str, Any]]:
    since = datetime.now(UTC) - timedelta(days=DAYS)
    last = _last_runs(conn)
    stats = _period_stats(conn, since)
    open_q = open_counts(conn)
    freshness_rows = fresh.freshness(conn, repo_root, pipeline_id)
    return [
        _pipeline_row(
            p,
            repo_root=repo_root,
            last=last,
            stats=stats,
            open_q=open_q,
            freshness_rows=freshness_rows,
        )
        for p in _pipeline_rows(conn, pipeline_id)
    ]


def list_pipelines(conn: psycopg.Connection[Any], repo_root: Path) -> dict[str, Any]:
    """``GET /pipelines``."""
    return {"items": _rows_for(conn, repo_root)}


# --- entities ---------------------------------------------------------------------------------


def entity_meta(conn: psycopg.Connection[Any], pipeline_id: str) -> list[Row]:
    return fetch_all(
        conn,
        "SELECT e.*, e.overlap::text AS overlap_text,"
        " (SELECT count(*) FROM ctl.column_map c WHERE c.pipeline_id = e.pipeline_id"
        "    AND c.entity = e.entity) AS columns,"
        " (SELECT count(*) FROM ctl.column_map c WHERE c.pipeline_id = e.pipeline_id"
        "    AND c.entity = e.entity AND c.is_pii) AS pii_columns,"
        " (SELECT count(*) FROM ctl.quality_rule q WHERE q.pipeline_id = e.pipeline_id"
        "    AND q.entity = e.entity) AS rules,"
        " w.last_value AS wm_last_value, w.last_run_id AS wm_last_run_id,"
        " w.updated_at AS wm_updated_at"
        " FROM ctl.pipeline_entity e"
        " LEFT JOIN ctl.watermark w USING (pipeline_id, entity)"
        " WHERE e.pipeline_id = %s ORDER BY e.entity",
        (pipeline_id,),
    )


def entity_row(conn: psycopg.Connection[Any], e: Row) -> dict[str, Any]:
    """An ``EntityRow``: metadata, watermark, rows per layer and open quarantine."""
    bronze = row_count(conn, e["bronze"])
    silver = row_count(conn, e["silver"])
    q = status_counts(conn, e["quarantine_table"])
    wm = None
    if e["wm_updated_at"] is not None:
        wm = {
            "last_value": e["wm_last_value"],
            "last_run_id": e["wm_last_run_id"],
            "updated_at": iso(e["wm_updated_at"]),
            "age_minutes": fresh.age_minutes(e["wm_updated_at"]),
        }
    return {
        "entity": e["entity"],
        "source_table": e["source_table"],
        "bronze": e["bronze"],
        "silver": e["silver"],
        "load_type": e["load_type"],
        "primary_key": list(e["primary_key"]),
        "watermark_column": e["watermark_column"],
        "overlap": e["overlap_text"],
        "source_filter": e["source_filter"],
        "quarantine_table": e["quarantine_table"],
        "enabled": e["enabled"],
        "columns": e["columns"],
        "pii_columns": e["pii_columns"],
        "rules": e["rules"],
        "watermark": wm,
        "rows": {
            "bronze": bronze["rows"],
            "silver": silver["rows"],
            "estimated": bronze["estimated"] or silver["estimated"],
        },
        "open_quarantine": None if q is None else q["open"],
    }


def rules(
    conn: psycopg.Connection[Any], pipeline_id: str, entity: str | None = None
) -> list[dict[str, Any]]:
    """Quality rules with the rows each quarantined (as first rule) in the last 7 days."""
    since = datetime.now(UTC) - timedelta(days=DAYS)
    found = fetch_all(
        conn,
        "SELECT q.rule_id, q.entity, q.kind, q.expression, q.severity, q.action, q.enabled,"
        " e.quarantine_table FROM ctl.quality_rule q"
        " JOIN ctl.pipeline_entity e USING (pipeline_id, entity)"
        " WHERE q.pipeline_id = %(pid)s AND (%(ent)s::text IS NULL OR q.entity = %(ent)s)"
        " ORDER BY q.entity, q.rule_id",
        {"pid": pipeline_id, "ent": entity},
    )
    counts: dict[str, int] = {}
    for t in quarantine_tables(conn, pipeline_id, entity):
        for rid, n in conn.execute(
            sql.SQL("SELECT rule_id, count(*) FROM {t} WHERE {at} >= %s GROUP BY rule_id").format(
                t=qualified(t.table), at=layout(conn, t.table).at_col
            ),
            (since,),
        ).fetchall():
            counts[rid] = counts.get(rid, 0) + int(n)
    return [
        {
            "rule_id": r["rule_id"],
            "entity": r["entity"],
            "kind": r["kind"],
            "expression": r["expression"],
            "severity": r["severity"],
            "action": r["action"],
            "enabled": r["enabled"],
            "quarantined_7d": counts.get(r["rule_id"], 0) if r["quarantine_table"] else None,
        }
        for r in found
    ]


# --- the pipeline page ------------------------------------------------------------------------


def config_versions(
    conn: psycopg.Connection[Any], pipeline_id: str, current: str
) -> list[dict[str, Any]]:
    rows = fetch_all(
        conn,
        "SELECT config_hash, min(run_id) AS first_run_id, min(started_at) AS first_seen,"
        " max(started_at) AS last_seen, count(*) AS runs FROM ctl.run WHERE pipeline_id = %s"
        " GROUP BY config_hash ORDER BY min(run_id)",
        (pipeline_id,),
    )
    out = [
        {
            "config_hash": r["config_hash"].strip(),
            "first_run_id": r["first_run_id"],
            "first_seen": iso(r["first_seen"]),
            "last_seen": iso(r["last_seen"]),
            "runs": r["runs"],
            "current": r["config_hash"].strip() == current,
        }
        for r in rows
    ]
    if not any(v["current"] for v in out):
        out.append(
            {
                "config_hash": current,
                "first_run_id": None,
                "first_seen": None,
                "last_seen": None,
                "runs": 0,
                "current": True,
            }
        )
    return out


def pipeline_detail(
    conn: psycopg.Connection[Any], repo_root: Path, pipeline_id: str
) -> dict[str, Any]:
    """``GET /pipelines/{pipeline_id}``."""
    found = _rows_for(conn, repo_root, pipeline_id)
    if not found:
        raise NotFound(f"pipeline {pipeline_id!r} not found")
    row = found[0]
    pf = pipeline_files(repo_root).get(pipeline_id)
    current = row["config_hash"]
    gold = []
    for table in gold_tables(pipeline_id):
        c = row_count(conn, table)
        gold.append({"table": table, "rows": c["rows"], "estimated": c["estimated"]})
    obs = pf.observability if pf is not None else None
    return {
        "pipeline": row,
        "config": {
            "hash": current,
            "path": pf.path if pf is not None else None,
            "yaml": pf.text if pf is not None else None,
            "file_hash": pf.file_hash if pf is not None else None,
            "versions": config_versions(conn, pipeline_id, current),
        },
        "entities": [entity_row(conn, e) for e in entity_meta(conn, pipeline_id)],
        "rules": rules(conn, pipeline_id),
        "gold": gold,
        "observability": obs
        if obs is not None
        else {
            "freshness_max_minutes": None,
            "volume_band": None,
            "null_rate": None,
            "distribution": None,
        },
    }


def require_entity(conn: psycopg.Connection[Any], pipeline_id: str, entity: str) -> Row:
    e = fetch_one(
        conn,
        "SELECT * FROM ctl.pipeline_entity WHERE pipeline_id = %s AND entity = %s",
        (pipeline_id, entity),
    )
    if e is None:
        raise NotFound(f"entity {entity!r} of pipeline {pipeline_id!r} not found")
    return e
