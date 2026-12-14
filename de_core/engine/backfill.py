"""Backfill tracking: one ``ctl.backfill`` row per requested range, one row per interval.

A backfill reloads a past period through the same task callables the DAG runs daily. Each
interval is bound to its own data interval (``interval_start``, ``interval_end``) and every load
MERGEs on its natural key, so rerunning an interval is safe and intervals can run side by side
(at most ``max_parallel``, 3 by default). Two intervals never MERGE the same table at the same
time: the runners take a table-level lock (:mod:`de_core.state.locks`) around stage and MERGE.

Lifecycle::

    create_backfill()   ctl.backfill (planned) + one ctl.backfill_interval row per day (pending)
    run_backfill()      runs pending/failed intervals, max_parallel at once, records each outcome
    record_interval()   records one outcome (used by run_backfill, or by hand for Airflow runs)
    failed_intervals()  what to rerun
    count_duplicates()  idempotency proof: natural keys that appear more than once

Return codes map to interval status: 0 and 1 succeeded, 2 no_new_data (also a success),
3 and 4 failed. A raised exception is recorded as failed with the error text.

The tables are created by :func:`ensure_backfill_tables` (idempotent DDL), not an Alembic
revision, so parallel branches don't add competing migration heads.
"""

from __future__ import annotations

import logging
import traceback
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time, timedelta
from typing import Any
from zoneinfo import ZoneInfo

import psycopg
from psycopg import sql

from de_core.errors import ConfigError, ReturnCode

log = logging.getLogger(__name__)

DEFAULT_TIMEZONE = "Asia/Dubai"
DEFAULT_MAX_PARALLEL = 3

DDL = """
CREATE TABLE IF NOT EXISTS ctl.backfill (
    backfill_id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    dag_id               text NOT NULL,
    from_date            date NOT NULL,
    to_date              date NOT NULL,
    timezone             text NOT NULL DEFAULT 'Asia/Dubai',
    max_parallel         smallint NOT NULL DEFAULT 3 CHECK (max_parallel BETWEEN 1 AND 16),
    status               text NOT NULL DEFAULT 'planned'
                             CHECK (status IN ('planned', 'running', 'succeeded', 'partial',
                                               'failed')),
    requested_by         text NOT NULL,
    requested_at         timestamptz NOT NULL DEFAULT now(),
    started_at           timestamptz,
    finished_at          timestamptz,
    intervals_total      integer NOT NULL DEFAULT 0 CHECK (intervals_total >= 0),
    intervals_succeeded  integer NOT NULL DEFAULT 0 CHECK (intervals_succeeded >= 0),
    intervals_failed     integer NOT NULL DEFAULT 0 CHECK (intervals_failed >= 0),
    duplicate_keys       bigint CHECK (duplicate_keys >= 0),
    notes                text,
    CHECK (to_date >= from_date)
);
CREATE INDEX IF NOT EXISTS backfill_dag_idx ON ctl.backfill (dag_id, requested_at DESC);

CREATE TABLE IF NOT EXISTS ctl.backfill_interval (
    backfill_id     bigint NOT NULL REFERENCES ctl.backfill ON DELETE CASCADE,
    interval_start  timestamptz NOT NULL,
    interval_end    timestamptz NOT NULL,
    status          text NOT NULL DEFAULT 'pending'
                        CHECK (status IN ('pending', 'running', 'succeeded', 'no_new_data',
                                          'failed')),
    return_code     smallint CHECK (return_code BETWEEN 0 AND 4),
    attempts        smallint NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    started_at      timestamptz,
    finished_at     timestamptz,
    error           text,
    PRIMARY KEY (backfill_id, interval_start),
    CHECK (interval_end > interval_start)
);
"""

#: Interval statuses that count as done for the backfill's progress.
DONE = ("succeeded", "no_new_data")


@dataclass
class IntervalOutcome:
    interval_start: datetime
    interval_end: datetime
    status: str
    return_code: int | None
    error: str | None = None


@dataclass
class BackfillStatus:
    backfill_id: int
    dag_id: str
    from_date: date
    to_date: date
    status: str
    max_parallel: int
    intervals_total: int
    intervals_succeeded: int
    intervals_failed: int
    duplicate_keys: int | None
    intervals: list[IntervalOutcome] = field(default_factory=list)


def ensure_backfill_tables(conn: psycopg.Connection[Any]) -> None:
    conn.execute(DDL)


def plan_intervals(
    from_date: date, to_date: date, tz: str = DEFAULT_TIMEZONE
) -> list[tuple[datetime, datetime]]:
    """Daily intervals ``[midnight, next midnight)`` in ``tz``, both dates inclusive."""
    if to_date < from_date:
        raise ConfigError(f"to_date {to_date} is before from_date {from_date}")
    zone = ZoneInfo(tz)
    out: list[tuple[datetime, datetime]] = []
    day = from_date
    while day <= to_date:
        start = datetime.combine(day, time(), tzinfo=zone)
        end = datetime.combine(day + timedelta(days=1), time(), tzinfo=zone)
        out.append((start.astimezone(UTC), end.astimezone(UTC)))
        day += timedelta(days=1)
    return out


def status_for(code: int) -> str:
    """Interval status for a task return code."""
    rc = ReturnCode(code)
    if rc in (ReturnCode.SUCCESS, ReturnCode.SUCCESS_WITH_QUARANTINE):
        return "succeeded"
    if rc is ReturnCode.NO_NEW_DATA:
        return "no_new_data"
    return "failed"


def create_backfill(
    conn: psycopg.Connection[Any],
    *,
    dag_id: str,
    from_date: date,
    to_date: date,
    requested_by: str,
    max_parallel: int = DEFAULT_MAX_PARALLEL,
    tz: str = DEFAULT_TIMEZONE,
    notes: str | None = None,
) -> int:
    """Register a backfill and its pending intervals; returns ``backfill_id``."""
    intervals = plan_intervals(from_date, to_date, tz)
    with conn.transaction():
        ensure_backfill_tables(conn)
        row = conn.execute(
            "INSERT INTO ctl.backfill (dag_id, from_date, to_date, timezone, max_parallel,"
            " requested_by, intervals_total, notes)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s) RETURNING backfill_id",
            (dag_id, from_date, to_date, tz, max_parallel, requested_by, len(intervals), notes),
        ).fetchone()
        assert row is not None
        backfill_id = int(row[0])
        with conn.cursor() as cur:
            cur.executemany(
                "INSERT INTO ctl.backfill_interval (backfill_id, interval_start, interval_end)"
                " VALUES (%s, %s, %s)",
                [(backfill_id, s, e) for s, e in intervals],
            )
    log.info(
        "backfill registered",
        extra={"backfill_id": backfill_id, "dag_id": dag_id, "intervals": len(intervals)},
    )
    return backfill_id


def _refresh(conn: psycopg.Connection[Any], backfill_id: int) -> None:
    """Recompute the counters and the overall status from the interval rows."""
    conn.execute(
        """
        UPDATE ctl.backfill b SET
            intervals_succeeded = c.done,
            intervals_failed = c.failed,
            status = CASE
                WHEN c.pending + c.running > 0 AND c.done + c.failed > 0 THEN 'running'
                WHEN c.pending + c.running > 0 THEN b.status
                WHEN c.failed = 0 THEN 'succeeded'
                WHEN c.done = 0 THEN 'failed'
                ELSE 'partial' END,
            finished_at = CASE WHEN c.pending + c.running = 0 THEN now() ELSE NULL END
        FROM (
            SELECT count(*) FILTER (WHERE status IN ('succeeded', 'no_new_data')) AS done,
                   count(*) FILTER (WHERE status = 'failed') AS failed,
                   count(*) FILTER (WHERE status = 'pending') AS pending,
                   count(*) FILTER (WHERE status = 'running') AS running
            FROM ctl.backfill_interval WHERE backfill_id = %(id)s
        ) c
        WHERE b.backfill_id = %(id)s
        """,
        {"id": backfill_id},
    )


def _lock_backfill(conn: psycopg.Connection[Any], backfill_id: int) -> None:
    """Row-lock the backfill so parallel intervals update its counters one at a time.

    Taken first in every interval transaction: under READ COMMITTED the statements after it
    see every interval committed before the lock was granted, so ``_refresh`` never counts
    from a stale snapshot.
    """
    conn.execute("SELECT 1 FROM ctl.backfill WHERE backfill_id = %s FOR UPDATE", (backfill_id,))


def mark_running(conn: psycopg.Connection[Any], backfill_id: int, interval_start: datetime) -> None:
    with conn.transaction():
        _lock_backfill(conn, backfill_id)
        conn.execute(
            "UPDATE ctl.backfill_interval SET status = 'running', attempts = attempts + 1,"
            " started_at = now(), finished_at = NULL, error = NULL"
            " WHERE backfill_id = %s AND interval_start = %s",
            (backfill_id, interval_start),
        )
        conn.execute(
            "UPDATE ctl.backfill SET status = 'running', started_at = coalesce(started_at, now())"
            " WHERE backfill_id = %s",
            (backfill_id,),
        )


def record_interval(
    conn: psycopg.Connection[Any],
    backfill_id: int,
    interval_start: datetime,
    *,
    return_code: int | None,
    error: str | None = None,
) -> str:
    """Record one interval's outcome; returns its status. ``return_code=None`` means it raised."""
    status = "failed" if return_code is None else status_for(return_code)
    with conn.transaction():
        _lock_backfill(conn, backfill_id)
        cur = conn.execute(
            "UPDATE ctl.backfill_interval SET status = %s, return_code = %s, error = %s,"
            " finished_at = now(), attempts = GREATEST(attempts, 1)"
            " WHERE backfill_id = %s AND interval_start = %s",
            (status, return_code, error, backfill_id, interval_start),
        )
        if cur.rowcount != 1:
            raise ConfigError(
                f"backfill {backfill_id} has no interval starting {interval_start.isoformat()}"
            )
        _refresh(conn, backfill_id)
    return status


def failed_intervals(
    conn: psycopg.Connection[Any], backfill_id: int
) -> list[tuple[datetime, datetime]]:
    """Intervals to rerun, oldest first."""
    rows = conn.execute(
        "SELECT interval_start, interval_end FROM ctl.backfill_interval"
        " WHERE backfill_id = %s AND status = 'failed' ORDER BY interval_start",
        (backfill_id,),
    ).fetchall()
    return [(r[0], r[1]) for r in rows]


def get_status(conn: psycopg.Connection[Any], backfill_id: int) -> BackfillStatus:
    row = conn.execute(
        "SELECT backfill_id, dag_id, from_date, to_date, status, max_parallel, intervals_total,"
        " intervals_succeeded, intervals_failed, duplicate_keys"
        " FROM ctl.backfill WHERE backfill_id = %s",
        (backfill_id,),
    ).fetchone()
    if row is None:
        raise ConfigError(f"no backfill {backfill_id}")
    out = BackfillStatus(*row)
    out.intervals = [
        IntervalOutcome(*r)
        for r in conn.execute(
            "SELECT interval_start, interval_end, status, return_code, error"
            " FROM ctl.backfill_interval WHERE backfill_id = %s ORDER BY interval_start",
            (backfill_id,),
        ).fetchall()
    ]
    return out


def list_backfills(
    conn: psycopg.Connection[Any], dag_id: str | None = None, limit: int = 20
) -> list[BackfillStatus]:
    ensure_backfill_tables(conn)
    ids = conn.execute(
        "SELECT backfill_id FROM ctl.backfill WHERE %(dag)s::text IS NULL OR dag_id = %(dag)s"
        " ORDER BY requested_at DESC, backfill_id DESC LIMIT %(n)s",
        {"dag": dag_id, "n": limit},
    ).fetchall()
    return [get_status(conn, int(r[0])) for r in ids]


TaskFn = Callable[..., int]


def run_backfill(
    dsn: str,
    backfill_id: int,
    task: TaskFn,
    *,
    only_failed: bool = False,
    max_parallel: int | None = None,
    task_params: dict[str, Any] | None = None,
) -> BackfillStatus:
    """Run the backfill's pending (or only its failed) intervals through ``task``.

    ``task`` is any DAG task callable: it receives ``interval_start`` and ``interval_end`` as
    ISO strings (like Airflow's rendered ``{{ data_interval_start }}``) plus ``task_params``,
    and returns a return code. Up to ``max_parallel`` intervals run at once, each in its own
    thread and database connection.
    """
    with psycopg.connect(dsn, autocommit=True, application_name="de_core.backfill") as conn:
        status = get_status(conn, backfill_id)
        wanted = ("failed",) if only_failed else ("pending", "failed")
        todo = [i for i in status.intervals if i.status in wanted]
    parallel = max(1, min(max_parallel or status.max_parallel, 16))
    params = dict(task_params or {})

    def one(item: IntervalOutcome) -> None:
        with psycopg.connect(dsn, autocommit=True, application_name="de_core.backfill") as c:
            mark_running(c, backfill_id, item.interval_start)
            try:
                code = task(
                    interval_start=item.interval_start.isoformat(),
                    interval_end=item.interval_end.isoformat(),
                    **params,
                )
            except Exception as exc:  # recorded and listed for rerun, never swallowed silently
                record_interval(
                    c,
                    backfill_id,
                    item.interval_start,
                    return_code=None,
                    error="".join(traceback.format_exception_only(exc)).strip()[:2000],
                )
                log.exception("backfill interval failed")
                return
            record_interval(c, backfill_id, item.interval_start, return_code=int(code))

    with ThreadPoolExecutor(max_workers=parallel, thread_name_prefix="backfill") as pool:
        list(pool.map(one, todo))
    with psycopg.connect(dsn, autocommit=True) as conn:
        return get_status(conn, backfill_id)


def count_duplicates(conn: psycopg.Connection[Any], table: str, keys: Sequence[str]) -> int:
    """Natural keys that appear more than once in ``table`` (0 after a correct backfill)."""
    if not keys:
        raise ConfigError("count_duplicates needs at least one key column")
    schema, _, name = table.rpartition(".")
    ident = sql.Identifier(schema, name) if schema else sql.Identifier(name)
    cols = sql.SQL(", ").join(sql.Identifier(k) for k in keys)
    row = conn.execute(
        sql.SQL("SELECT count(*) FROM (SELECT 1 FROM {} GROUP BY {} HAVING count(*) > 1) d").format(
            ident, cols
        )
    ).fetchone()
    return int(row[0]) if row else 0


def verify(
    conn: psycopg.Connection[Any], backfill_id: int, checks: Sequence[tuple[str, Sequence[str]]]
) -> int:
    """Count duplicate natural keys across ``checks`` and store the total on the backfill."""
    total = sum(count_duplicates(conn, table, keys) for table, keys in checks)
    with conn.transaction():
        conn.execute(
            "UPDATE ctl.backfill SET duplicate_keys = %s WHERE backfill_id = %s",
            (total, backfill_id),
        )
    return total
