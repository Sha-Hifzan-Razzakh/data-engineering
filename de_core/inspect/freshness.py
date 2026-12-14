"""Freshness: how long ago each entity's watermark moved, against its ``freshness_max``.

``freshness_max_minutes`` comes from the pipeline YAML (the entity's ``observability``, else
the pipeline default); ``stale`` is ``null`` when the YAML sets no ``freshness_max``.
"""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import psycopg

from de_core.inspect.configs import freshness_minutes, pipeline_files
from de_core.inspect.db import fetch_all, iso


def age_minutes(updated_at: datetime | None, now: datetime | None = None) -> int | None:
    if updated_at is None:
        return None
    delta = (now or datetime.now(UTC)) - updated_at
    return max(int(delta.total_seconds() // 60), 0)


def is_stale(age: int | None, max_minutes: float | None) -> bool | None:
    if age is None or max_minutes is None:
        return None
    return age > max_minutes


def freshness(
    conn: psycopg.Connection[Any], repo_root: Path, pipeline_id: str | None = None
) -> list[dict[str, Any]]:
    """One row per entity with a watermark; stale first, then oldest first."""
    files = pipeline_files(repo_root)
    rows = fetch_all(
        conn,
        "SELECT w.pipeline_id, w.entity, w.last_value, w.updated_at FROM ctl.watermark w"
        " JOIN ctl.pipeline_entity e USING (pipeline_id, entity)"
        " WHERE e.enabled AND (%(pid)s::text IS NULL OR w.pipeline_id = %(pid)s)"
        " ORDER BY w.pipeline_id, w.entity",
        {"pid": pipeline_id},
    )
    now = datetime.now(UTC)
    out = []
    for r in rows:
        age = age_minutes(r["updated_at"], now)
        limit = freshness_minutes(files.get(r["pipeline_id"]), r["entity"])
        out.append(
            {
                "pipeline_id": r["pipeline_id"],
                "entity": r["entity"],
                "last_value": r["last_value"],
                "updated_at": iso(r["updated_at"]),
                "age_minutes": age,
                "freshness_max_minutes": limit,
                "stale": is_stale(age, limit),
            }
        )
    out.sort(key=lambda f: (f["stale"] is not True, -(f["age_minutes"] or 0)))
    return out


def stale_count(rows: list[dict[str, Any]], pipeline_id: str | None = None) -> int:
    return sum(1 for f in rows if f["stale"] is True and pipeline_id in (None, f["pipeline_id"]))
