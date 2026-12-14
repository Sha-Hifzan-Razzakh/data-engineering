"""The overview: tiles, runs and rows per day, failing runs, freshness and breaches.

Days are UTC calendar days; ``series`` has one entry per day of the period, oldest first,
including days without runs.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import psycopg

from de_core.inspect import freshness as fresh
from de_core.inspect.db import fetch_all, fetch_one, iso, num
from de_core.inspect.errors import BadRequest
from de_core.inspect.quarantine import open_counts

MAX_DAYS = 366
LIST_LIMIT = 50


def _since(days: int, now: datetime) -> datetime:
    """Midnight UTC at the start of the period (today counts as one day)."""
    today = now.astimezone(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
    return today - timedelta(days=days - 1)


def overview(conn: psycopg.Connection[Any], repo_root: Path, days: int = 7) -> dict[str, Any]:
    """``GET /overview?days=``."""
    if days < 1 or days > MAX_DAYS:
        raise BadRequest(f"days must be between 1 and {MAX_DAYS}")
    now = datetime.now(UTC)
    since = _since(days, now)
    counts = fetch_one(
        conn,
        "SELECT count(*) AS pipelines, count(*) FILTER (WHERE enabled) AS enabled_pipelines"
        " FROM ctl.pipeline",
    )
    runs = fetch_one(
        conn,
        "SELECT count(*) AS runs,"
        " count(*) FILTER (WHERE status = 'succeeded') AS succeeded,"
        " count(*) FILTER (WHERE status = 'failed') AS failed,"
        " count(*) FILTER (WHERE status = 'skipped') AS skipped,"
        " count(*) FILTER (WHERE status = 'running') AS running,"
        " COALESCE(sum(rows_read), 0) AS rows_read,"
        " COALESCE(sum(rows_written), 0) AS rows_written,"
        " COALESCE(sum(rows_quarantined), 0) AS rows_quarantined,"
        " (SELECT count(*) FROM ctl.observation o JOIN ctl.run r2 USING (run_id)"
        "   WHERE o.breached AND r2.started_at >= %(since)s) AS breaches"
        " FROM ctl.run WHERE started_at >= %(since)s",
        {"since": since},
    )
    assert counts is not None and runs is not None
    freshness_rows = fresh.freshness(conn, repo_root)
    tiles = {
        **{k: int(v) for k, v in counts.items()},
        **{k: int(v) for k, v in runs.items()},
        "stale_entities": fresh.stale_count(freshness_rows),
        "open_quarantine": sum(open_counts(conn).values()),
    }
    per_day = {
        r["day"]: r
        for r in fetch_all(
            conn,
            "SELECT (started_at AT TIME ZONE 'UTC')::date AS day,"
            " count(*) FILTER (WHERE status = 'succeeded') AS succeeded,"
            " count(*) FILTER (WHERE status = 'failed') AS failed,"
            " count(*) FILTER (WHERE status = 'skipped') AS skipped,"
            " COALESCE(sum(rows_written), 0) AS rows_written,"
            " COALESCE(sum(rows_quarantined), 0) AS rows_quarantined"
            " FROM ctl.run WHERE started_at >= %s GROUP BY 1",
            (since,),
        )
    }
    series = []
    for i in range(days):
        day = (since + timedelta(days=i)).date()
        r = per_day.get(day)
        series.append(
            {
                "day": day.isoformat(),
                **{
                    k: int(r[k]) if r else 0
                    for k in ("succeeded", "failed", "skipped", "rows_written", "rows_quarantined")
                },
            }
        )
    failing = [
        {
            "pipeline_id": r["pipeline_id"],
            "run_id": r["run_id"],
            "started_at": iso(r["started_at"]),
            "return_code": r["return_code"],
            "failed_step": (r["params"].get("failed_step") or r["step"] or "").removeprefix(
                "failed:"
            )
            or None,
            "entity": r["entity"],
            "message": r["message"],
        }
        for r in fetch_all(
            conn,
            "SELECT r.pipeline_id, r.run_id, r.started_at, r.return_code, r.params,"
            " s.step, s.entity, s.message FROM ctl.run r"
            " LEFT JOIN LATERAL (SELECT step, entity, message FROM ctl.step_log"
            "   WHERE run_id = r.run_id AND status = 'failed' ORDER BY step_no DESC LIMIT 1) s"
            "   ON true"
            " WHERE r.status = 'failed' AND r.started_at >= %s"
            " ORDER BY r.started_at DESC, r.run_id DESC LIMIT %s",
            (since, LIST_LIMIT),
        )
    ]
    breaches = [
        {
            "run_id": r["run_id"],
            "pipeline_id": r["pipeline_id"],
            "entity": r["entity"],
            "metric": r["metric"],
            "value": num(r["value"]),
            "expected_low": num(r["expected_low"]),
            "expected_high": num(r["expected_high"]),
            "observed_at": iso(r["observed_at"]),
        }
        for r in fetch_all(
            conn,
            "SELECT o.run_id, r.pipeline_id, o.entity, o.metric, o.value, o.expected_low,"
            " o.expected_high, o.observed_at FROM ctl.observation o JOIN ctl.run r USING (run_id)"
            " WHERE o.breached AND r.started_at >= %s"
            " ORDER BY o.observed_at DESC, o.run_id DESC, o.entity, o.metric LIMIT %s",
            (since, LIST_LIMIT),
        )
    ]
    return {
        "days": days,
        "generated_at": iso(now),
        "tiles": tiles,
        "series": series,
        "failing": failing,
        "freshness": freshness_rows,
        "breaches": breaches,
    }
