"""Backfills: ``ctl.backfill`` and its intervals. The tables are created on first use
(``ensure_backfill_tables``); when they do not exist there are simply no backfills."""

from __future__ import annotations

from typing import Any

import psycopg

from de_core.inspect.db import Row, duration_ms, fetch_all, iso, table_exists
from de_core.inspect.errors import NotFound

INTERVAL_STATUSES = ("pending", "running", "succeeded", "no_new_data", "failed")
LIMIT = 200

_SELECT = """
SELECT b.backfill_id, b.dag_id, b.from_date, b.to_date, b.status, b.requested_by,
       b.requested_at, b.started_at, b.finished_at, b.intervals_total, b.intervals_succeeded,
       b.intervals_failed, b.duplicate_keys, b.timezone, b.max_parallel, b.notes,
       count(i.*) FILTER (WHERE i.status = 'pending') AS pending,
       count(i.*) FILTER (WHERE i.status = 'running') AS running,
       count(i.*) FILTER (WHERE i.status = 'succeeded') AS succeeded,
       count(i.*) FILTER (WHERE i.status = 'no_new_data') AS no_new_data,
       count(i.*) FILTER (WHERE i.status = 'failed') AS failed
FROM ctl.backfill b LEFT JOIN ctl.backfill_interval i USING (backfill_id)
"""


def _row(r: Row) -> dict[str, Any]:
    return {
        "backfill_id": r["backfill_id"],
        "dag_id": r["dag_id"],
        "from_date": iso(r["from_date"]),
        "to_date": iso(r["to_date"]),
        "status": r["status"],
        "requested_by": r["requested_by"],
        "requested_at": iso(r["requested_at"]),
        "started_at": iso(r["started_at"]),
        "finished_at": iso(r["finished_at"]),
        "intervals_total": r["intervals_total"],
        "intervals_succeeded": r["intervals_succeeded"],
        "intervals_failed": r["intervals_failed"],
        "duplicate_keys": r["duplicate_keys"],
        "timezone": r["timezone"],
        "max_parallel": r["max_parallel"],
        "notes": r["notes"],
        "counts": {k: int(r[k]) for k in INTERVAL_STATUSES},
    }


def _exists(conn: psycopg.Connection[Any]) -> bool:
    return table_exists(conn, "ctl.backfill") and table_exists(conn, "ctl.backfill_interval")


def list_backfills(conn: psycopg.Connection[Any]) -> dict[str, Any]:
    """``GET /backfills``: newest first (at most 200)."""
    if not _exists(conn):
        return {"items": []}
    rows = fetch_all(
        conn,
        _SELECT + " GROUP BY b.backfill_id ORDER BY b.requested_at DESC, b.backfill_id DESC"
        " LIMIT %s",
        (LIMIT,),
    )
    return {"items": [_row(r) for r in rows]}


def backfill_detail(conn: psycopg.Connection[Any], backfill_id: int) -> dict[str, Any]:
    """``GET /backfills/{id}``: the backfill plus every interval in order."""
    if not _exists(conn):
        raise NotFound(f"backfill {backfill_id} not found")
    rows = fetch_all(
        conn, _SELECT + " WHERE b.backfill_id = %s GROUP BY b.backfill_id", (backfill_id,)
    )
    if not rows:
        raise NotFound(f"backfill {backfill_id} not found")
    out = _row(rows[0])
    out["intervals"] = [
        {
            "interval_start": iso(i["interval_start"]),
            "interval_end": iso(i["interval_end"]),
            "status": i["status"],
            "return_code": i["return_code"],
            "attempts": i["attempts"],
            "started_at": iso(i["started_at"]),
            "finished_at": iso(i["finished_at"]),
            "duration_ms": duration_ms(i["started_at"], i["finished_at"]),
            "error": i["error"],
        }
        for i in fetch_all(
            conn,
            "SELECT * FROM ctl.backfill_interval WHERE backfill_id = %s ORDER BY interval_start",
            (backfill_id,),
        )
    ]
    return out
