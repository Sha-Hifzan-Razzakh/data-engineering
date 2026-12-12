"""Runs: the run list (filters, paging, CSV) and the run report.

A ``RunRow`` is built from ``ctl.run`` plus what the engine recorded around it:
``mode``/``attempts``/``retries`` from ``params`` (``null`` when not recorded; ``retries`` is
the sum of the per-step retry counts), ``breaches`` from ``ctl.observation``,
``config_changed`` against the previous run of the same pipeline and ``failed_step`` (failed
runs only) from ``params.failed_step``, else the last failed ``ctl.step_log`` row.
"""

from __future__ import annotations

import csv
import io
from collections import Counter
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from typing import Any

import psycopg
from psycopg import sql

from de_core.inspect.db import (
    Row,
    duration_ms,
    fetch_all,
    fetch_one,
    iso,
    num,
    page_bounds,
    paged,
    qualified,
    scalar,
    table_exists,
)
from de_core.inspect.errors import BadRequest, NotFound
from de_core.inspect.quarantine import layout

STATUSES = ("running", "succeeded", "failed", "skipped")
CSV_LIMIT = 10_000
HISTORY = 10
NOT_RECORDED = "not_recorded"

RUN_COLUMNS = (
    "run_id",
    "pipeline_id",
    "status",
    "return_code",
    "mode",
    "started_at",
    "ended_at",
    "duration_ms",
    "attempts",
    "retries",
    "rows_read",
    "rows_written",
    "rows_quarantined",
    "breaches",
    "config_hash",
    "config_changed",
    "failed_step",
)

#: Reconciliation layers in flow order (src -> bronze -> silver -> gold).
LAYER_ORDER = ("src", "api", "file", "bronze", "quarantine", "silver", "gold", "sink")


@dataclass(frozen=True)
class RunFilters:
    pipeline_id: str | None = None
    status: str | None = None
    mode: str | None = None
    date_from: date | datetime | None = None
    date_to: date | datetime | None = None
    has_breach: bool | None = None

    def validate(self) -> RunFilters:
        if self.status is not None and self.status not in STATUSES:
            raise BadRequest(f"status must be one of {', '.join(STATUSES)}")
        lo, hi = self.bounds()
        if lo is not None and hi is not None and hi < lo:
            raise BadRequest("date_to is before date_from")
        return self

    def bounds(self) -> tuple[datetime | None, datetime | None]:
        """``[from, to)`` on ``started_at``; a date ``to`` includes that whole day."""
        return _start(self.date_from), _end(self.date_to)


def _start(value: date | datetime | None) -> datetime | None:
    if value is None or isinstance(value, datetime):
        return _aware(value)
    return datetime.combine(value, time(), tzinfo=UTC)


def _end(value: date | datetime | None) -> datetime | None:
    if value is None or isinstance(value, datetime):
        return _aware(value)
    return datetime.combine(value + timedelta(days=1), time(), tzinfo=UTC)


def _aware(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    return value if value.tzinfo else value.replace(tzinfo=UTC)


# --- RunRow -----------------------------------------------------------------------------------

_RUNS_CTE = """
WITH runs AS (
    SELECT r.*,
           lag(r.config_hash) OVER w AS previous_config_hash,
           lag(r.run_id) OVER w AS previous_run_id,
           lead(r.run_id) OVER w AS next_run_id
    FROM ctl.run r
    WHERE {pipeline}
    WINDOW w AS (PARTITION BY r.pipeline_id ORDER BY r.run_id)
)
"""

_RUN_SELECT = """
SELECT r.run_id, r.pipeline_id, r.status, r.return_code, r.params, r.started_at, r.ended_at,
       r.rows_read, r.rows_written, r.rows_quarantined, r.config_hash,
       r.previous_config_hash, r.previous_run_id, r.next_run_id,
       (SELECT count(*) FROM ctl.observation o WHERE o.run_id = r.run_id AND o.breached)
           AS breaches,
       (SELECT s.step FROM ctl.step_log s WHERE s.run_id = r.run_id AND s.status = 'failed'
        ORDER BY s.step_no DESC LIMIT 1) AS last_failed_step
FROM runs r
"""


def _where(f: RunFilters) -> tuple[sql.Composable, dict[str, Any]]:
    parts: list[sql.Composable] = [sql.SQL("true")]
    params: dict[str, Any] = {}
    if f.status is not None:
        parts.append(sql.SQL("r.status = %(status)s"))
        params["status"] = f.status
    if f.mode is not None:
        parts.append(sql.SQL("r.params ->> 'mode' = %(mode)s"))
        params["mode"] = f.mode
    lo, hi = f.bounds()
    if lo is not None:
        parts.append(sql.SQL("r.started_at >= %(date_from)s"))
        params["date_from"] = lo
    if hi is not None:
        parts.append(sql.SQL("r.started_at < %(date_to)s"))
        params["date_to"] = hi
    if f.has_breach is not None:
        exists = sql.SQL(
            "EXISTS (SELECT 1 FROM ctl.observation o WHERE o.run_id = r.run_id AND o.breached)"
        )
        parts.append(exists if f.has_breach else sql.SQL("NOT ") + exists)
    return sql.SQL(" AND ").join(parts), params


def _cte(pipeline_id: str | None) -> tuple[sql.Composed, dict[str, Any]]:
    if pipeline_id is None:
        return sql.SQL(_RUNS_CTE).format(pipeline=sql.SQL("true")), {}
    return (
        sql.SQL(_RUNS_CTE).format(pipeline=sql.SQL("r.pipeline_id = %(pipeline_id)s")),
        {"pipeline_id": pipeline_id},
    )


def _retries(params: dict[str, Any]) -> int | None:
    value = params.get("retries")
    if not isinstance(value, dict):
        return None
    return sum(int(v) for v in value.values() if isinstance(v, int | float))


def _int_or_none(value: Any) -> int | None:
    return int(value) if isinstance(value, int | float) and not isinstance(value, bool) else None


def _failed_step(row: Row) -> str | None:
    if row["status"] != "failed":
        return None
    step = row["params"].get("failed_step") or row["last_failed_step"]
    if not step:
        return None
    return str(step).removeprefix("failed:")


def run_row(row: Row) -> dict[str, Any]:
    """A ``RunRow`` from one row of the runs query."""
    params: dict[str, Any] = row["params"] or {}
    mode = params.get("mode")
    prev = row["previous_config_hash"]
    return {
        "run_id": row["run_id"],
        "pipeline_id": row["pipeline_id"],
        "status": row["status"],
        "return_code": row["return_code"],
        "mode": str(mode) if mode is not None else None,
        "started_at": iso(row["started_at"]),
        "ended_at": iso(row["ended_at"]),
        "duration_ms": duration_ms(row["started_at"], row["ended_at"]),
        "attempts": _int_or_none(params.get("attempts")),
        "retries": _retries(params),
        "rows_read": row["rows_read"],
        "rows_written": row["rows_written"],
        "rows_quarantined": row["rows_quarantined"],
        "breaches": row["breaches"],
        "config_hash": row["config_hash"].strip() if row["config_hash"] else None,
        "config_changed": prev is not None and prev != row["config_hash"],
        "failed_step": _failed_step(row),
    }


def _query_runs(
    conn: psycopg.Connection[Any],
    f: RunFilters,
    *,
    limit: int | None,
    offset: int = 0,
) -> list[Row]:
    cte, params = _cte(f.pipeline_id)
    where, wparams = _where(f)
    q = cte + sql.SQL(_RUN_SELECT) + sql.SQL(" WHERE ") + where + sql.SQL(" ORDER BY r.run_id DESC")
    if limit is not None:
        q += sql.SQL(" LIMIT %(limit)s OFFSET %(offset)s")
        params |= {"limit": limit, "offset": offset}
    return fetch_all(conn, q, params | wparams)


def _count_runs(conn: psycopg.Connection[Any], f: RunFilters) -> int:
    where, params = _where(f)
    q = sql.SQL("SELECT count(*) FROM ctl.run r WHERE ") + where
    if f.pipeline_id is not None:
        q += sql.SQL(" AND r.pipeline_id = %(pipeline_id)s")
        params["pipeline_id"] = f.pipeline_id
    return int(scalar(conn, q, params))


def require_pipeline(conn: psycopg.Connection[Any], pipeline_id: str) -> None:
    if scalar(conn, "SELECT 1 FROM ctl.pipeline WHERE pipeline_id = %s", (pipeline_id,)) is None:
        raise NotFound(f"pipeline {pipeline_id!r} not found")


def list_runs(
    conn: psycopg.Connection[Any],
    filters: RunFilters | None = None,
    *,
    page: int = 1,
    page_size: int = 50,
) -> dict[str, Any]:
    """``GET /runs`` (and ``/pipelines/{id}/runs`` with ``filters.pipeline_id``): paged."""
    f = (filters or RunFilters()).validate()
    page, page_size = page_bounds(page, page_size)
    if f.pipeline_id is not None:
        require_pipeline(conn, f.pipeline_id)
    rows = _query_runs(conn, f, limit=page_size, offset=(page - 1) * page_size)
    return paged([run_row(r) for r in rows], _count_runs(conn, f), page, page_size)


def recent_runs(
    conn: psycopg.Connection[Any], pipeline_id: str | None = None, limit: int = 50
) -> list[dict[str, Any]]:
    return [run_row(r) for r in _query_runs(conn, RunFilters(pipeline_id), limit=limit)]


def runs_csv_rows(
    conn: psycopg.Connection[Any], filters: RunFilters | None = None
) -> list[dict[str, Any]]:
    """The run list for ``GET /runs.csv``: same filters, no paging, at most 10,000 rows."""
    f = (filters or RunFilters()).validate()
    if f.pipeline_id is not None:
        require_pipeline(conn, f.pipeline_id)
    return [run_row(r) for r in _query_runs(conn, f, limit=CSV_LIMIT)]


def to_csv(rows: list[dict[str, Any]]) -> str:
    """RunRows as CSV text with a header row (``null`` is an empty cell)."""
    out = io.StringIO()
    writer = csv.DictWriter(out, fieldnames=list(RUN_COLUMNS), lineterminator="\n")
    writer.writeheader()
    for r in rows:
        writer.writerow({k: "" if r[k] is None else r[k] for k in RUN_COLUMNS})
    return out.getvalue()


# --- the run report ---------------------------------------------------------------------------


def _run(conn: psycopg.Connection[Any], run_id: int) -> Row:
    pid = scalar(conn, "SELECT pipeline_id FROM ctl.run WHERE run_id = %s", (run_id,))
    if pid is None:
        raise NotFound(f"run {run_id} not found")
    cte, params = _cte(str(pid))
    q = cte + sql.SQL(_RUN_SELECT) + sql.SQL(" WHERE r.run_id = %(run_id)s")
    row = fetch_one(conn, q, params | {"run_id": run_id})
    assert row is not None
    return row


def steps(conn: psycopg.Connection[Any], run_id: int) -> list[dict[str, Any]]:
    """``ctl.step_log`` in order; ``attempt`` counts repeats of the same step and entity."""
    seen: Counter[tuple[str, str | None]] = Counter()
    out = []
    for s in fetch_all(
        conn,
        "SELECT step_no, step, entity, status, return_code, rows, message, started_at, ended_at"
        " FROM ctl.step_log WHERE run_id = %s ORDER BY step_no",
        (run_id,),
    ):
        seen[(s["step"], s["entity"])] += 1
        out.append(
            {
                "step_no": s["step_no"],
                "step": s["step"],
                "entity": s["entity"],
                "status": s["status"],
                "return_code": s["return_code"],
                "rows": s["rows"],
                "message": s["message"],
                "started_at": iso(s["started_at"]),
                "ended_at": iso(s["ended_at"]),
                "duration_ms": duration_ms(s["started_at"], s["ended_at"]),
                "attempt": seen[(s["step"], s["entity"])],
            }
        )
    return out


def _entity_meta(conn: psycopg.Connection[Any], pipeline_id: str) -> dict[str, Row]:
    rows = fetch_all(
        conn,
        "SELECT entity, bronze, silver, quarantine_table, primary_key FROM ctl.pipeline_entity"
        " WHERE pipeline_id = %s",
        (pipeline_id,),
    )
    return {r["entity"]: r for r in rows}


def _windows(params: dict[str, Any]) -> dict[str, Any] | None:
    w = params.get("windows")
    return w if isinstance(w, dict) else None


def _previous_marks(
    conn: psycopg.Connection[Any], pipeline_id: str, run_id: int
) -> list[tuple[int, str, dict[str, Any]]]:
    """``(run_id, status, windows)`` of the pipeline's incremental runs up to ``run_id``."""
    rows = conn.execute(
        "SELECT run_id, status, params -> 'windows' FROM ctl.run WHERE pipeline_id = %s"
        " AND run_id <= %s AND params ->> 'mode' = 'incremental'"
        " AND jsonb_typeof(params -> 'windows') = 'object' ORDER BY run_id",
        (pipeline_id, run_id),
    ).fetchall()
    return [(int(r[0]), str(r[1]), dict(r[2])) for r in rows]


def _window(
    params: dict[str, Any],
    entity: str,
    run_id: int,
    marks: list[tuple[int, str, dict[str, Any]]],
) -> dict[str, Any] | None:
    """``{"from", "to"}`` read by this run for the entity, or None when not recorded.

    Incremental: ``to`` is ``params.windows[entity]``, ``from`` the watermark the last earlier
    successful run left (before the configured overlap). Backfill: ``params.backfill``.
    """
    if params.get("mode") == "backfill":
        bf = params.get("backfill")
        if isinstance(bf, list) and len(bf) == 2:
            return {"from": bf[0], "to": bf[1]}
        return None
    windows = _windows(params)
    if windows is None or windows.get(entity) is None:
        return None
    start = None
    for rid, status, w in marks:
        if rid < run_id and status == "succeeded" and w.get(entity) is not None:
            start = w[entity]
    return {"from": start, "to": windows[entity]}


def _watermark_after(
    entity: str, run_id: int, marks: list[tuple[int, str, dict[str, Any]]]
) -> str | None:
    """The entity's watermark once this run ended: the window high of the last successful
    incremental run up to and including it."""
    value = None
    for rid, status, w in marks:
        if rid <= run_id and status == "succeeded" and w.get(entity) is not None:
            value = w[entity]
    return value


def _base_entity(name: str, known: set[str]) -> str:
    base = name.split(":", 1)[0]
    return base if base in known else name


def _run_entities(
    conn: psycopg.Connection[Any], row: Row, step_rows: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    run_id, pid = row["run_id"], row["pipeline_id"]
    params: dict[str, Any] = row["params"] or {}
    meta = _entity_meta(conn, pid)
    known = set(meta)
    recon = fetch_all(
        conn,
        "SELECT entity, layer, row_count, amount_total, matches_source FROM ctl.reconciliation"
        " WHERE run_id = %s ORDER BY checked_at, entity, layer",
        (run_id,),
    )
    order: list[str] = []
    for s in step_rows:
        if s["entity"] in known and s["entity"] not in order:
            order.append(s["entity"])
    for r in recon:
        name = _base_entity(r["entity"], known)
        if name not in order:
            order.append(name)
    marks = _previous_marks(conn, pid, run_id)
    out = []
    for name in order:
        layers = [r for r in recon if _base_entity(r["entity"], known) == name]
        layers.sort(
            key=lambda r: LAYER_ORDER.index(r["layer"]) if r["layer"] in LAYER_ORDER else 99
        )
        bronze = next((r["row_count"] for r in layers if r["layer"] == "bronze"), None)
        quarantined = next((r["row_count"] for r in layers if r["layer"] == "quarantine"), None)
        m = meta.get(name)
        if m is not None:
            if bronze is None and table_exists(conn, m["bronze"]):
                bronze = scalar(
                    conn,
                    sql.SQL("SELECT count(*) FROM {} WHERE _run_id = %s").format(
                        qualified(m["bronze"])
                    ),
                    (run_id,),
                )
            if table_exists(conn, m["quarantine_table"]):
                qt = m["quarantine_table"]
                quarantined = scalar(
                    conn,
                    sql.SQL("SELECT count(*) FROM {t} WHERE {run} = %s").format(
                        t=qualified(qt), run=layout(conn, qt).run_col
                    ),
                    (run_id,),
                )
        window = _window(params, name, run_id, marks) if m is not None else None
        out.append(
            {
                "entity": name,
                "bronze_rows": bronze,
                "quarantined": quarantined,
                "reconciliation": [
                    {
                        "layer": r["layer"],
                        "row_count": r["row_count"],
                        "amount_total": None
                        if r["amount_total"] is None
                        else str(r["amount_total"]),
                        "matches_source": r["matches_source"],
                        "check": r["entity"],
                    }
                    for r in layers
                ],
                "window": window,
                "window_note": None if window is not None else NOT_RECORDED,
                "watermark_after": _watermark_after(name, run_id, marks) if m else None,
            }
        )
    return out


def _quality(conn: psycopg.Connection[Any], pipeline_id: str, run_id: int) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for name, m in sorted(_entity_meta(conn, pipeline_id).items()):
        if not table_exists(conn, m["quarantine_table"]):
            continue
        qt = m["quarantine_table"]
        rows = fetch_all(
            conn,
            sql.SQL(
                "SELECT q.rule_id, count(*) AS rows, r.kind, r.severity, r.action"
                " FROM {t} q LEFT JOIN ctl.quality_rule r ON r.rule_id = q.rule_id"
                " WHERE q.{run} = %s GROUP BY q.rule_id, r.kind, r.severity, r.action"
                " ORDER BY count(*) DESC, q.rule_id"
            ).format(t=qualified(qt), run=layout(conn, qt).run_col),
            (run_id,),
        )
        out.extend(
            {
                "entity": name,
                "rule_id": r["rule_id"],
                "kind": r["kind"],
                "severity": r["severity"],
                "action": r["action"],
                "rows": r["rows"],
            }
            for r in rows
        )
    return out


def _observations(
    conn: psycopg.Connection[Any], pipeline_id: str, run_id: int
) -> list[dict[str, Any]]:
    obs = fetch_all(
        conn,
        "SELECT entity, metric, value, expected_low, expected_high, breached, observed_at"
        " FROM ctl.observation WHERE run_id = %s ORDER BY entity, metric",
        (run_id,),
    )
    history = fetch_all(
        conn,
        "SELECT o.entity, o.metric, o.run_id, o.value FROM ctl.observation o"
        " JOIN ctl.run r USING (run_id)"
        " JOIN (SELECT run_id FROM ctl.run WHERE pipeline_id = %(pid)s AND run_id < %(run)s"
        "       AND run_id IN (SELECT run_id FROM ctl.observation)"
        "       ORDER BY run_id DESC LIMIT %(n)s) recent USING (run_id)"
        " WHERE r.pipeline_id = %(pid)s ORDER BY o.run_id",
        {"pid": pipeline_id, "run": run_id, "n": HISTORY},
    )
    by_key: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for h in history:
        by_key.setdefault((h["entity"], h["metric"]), []).append(
            {"run_id": h["run_id"], "value": num(h["value"])}
        )
    return [
        {
            "entity": o["entity"],
            "metric": o["metric"],
            "value": num(o["value"]),
            "expected_low": num(o["expected_low"]),
            "expected_high": num(o["expected_high"]),
            "breached": o["breached"],
            "observed_at": iso(o["observed_at"]),
            "history": by_key.get((o["entity"], o["metric"]), []),
        }
        for o in obs
    ]


def run_report(conn: psycopg.Connection[Any], run_id: int) -> dict[str, Any]:
    """``GET /runs/{run_id}``."""
    row = _run(conn, run_id)
    run = run_row(row)
    run.update(
        {
            "params": row["params"] or {},
            "previous_run_id": row["previous_run_id"],
            "next_run_id": row["next_run_id"],
            "previous_config_hash": (
                row["previous_config_hash"].strip() if row["previous_config_hash"] else None
            ),
        }
    )
    step_rows = steps(conn, run_id)
    return {
        "run": run,
        "steps": step_rows,
        "entities": _run_entities(conn, row, step_rows),
        "quality": _quality(conn, row["pipeline_id"], run_id),
        "observations": _observations(conn, row["pipeline_id"], run_id),
    }
