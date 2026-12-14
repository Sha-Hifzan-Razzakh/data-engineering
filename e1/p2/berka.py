"""Berka replay task callables for the ``e1_berka_daily`` DAG (P2 DAG set).

Each DAG interval replays exactly one Berka day into ``src`` and then runs the P1 engine
(``engine run``: extract, validate, silver, gold, watermark) once.

Idempotency: ``ctl.replay_interval`` records which replay day an interval produced. A rerun
of an interval that is already recorded doesn't advance the clock again and returns code 2.
The row is written as ``pending`` before the advance and marked ``done`` after it, so a run
that dies between the two is completed on the rerun instead of replaying a second day.
"""

from __future__ import annotations

import logging
import os
from datetime import date, datetime
from typing import Any

import psycopg

from de_core.config import LoadedConfig, load_config
from de_core.engine import run_pipeline
from de_core.errors import ReturnCode
from e1.p2.common import REPO, interval, target_dsn
from e1.replay import engine as replay

log = logging.getLogger(__name__)

P1_PIPELINE = REPO / "specs" / "E1-uae-bank" / "P1-core-banking-batch" / "pipeline.yaml"
#: Serialises replay advances across DAG runs (a session-level advisory lock).
LOCK_KEY = "e1_replay_interval"

DDL = """
CREATE TABLE IF NOT EXISTS ctl.replay_interval (
    interval_start timestamptz PRIMARY KEY,
    interval_end   timestamptz NOT NULL,
    replay_date    date,
    status         text NOT NULL CHECK (status IN ('pending', 'done', 'exhausted')),
    recorded_at    timestamptz NOT NULL DEFAULT now()
)
"""


def load_p1(dsn: str) -> LoadedConfig:
    env = {**os.environ}
    env.setdefault("E1BANK_DSN", dsn)
    return load_config(P1_PIPELINE, env=env)


def _clock(conn: psycopg.Connection[Any]) -> date:
    row = conn.execute("SELECT replay_date FROM src.replay_clock WHERE id = 1").fetchone()
    if row is None:
        raise replay.ReplayError("src.replay_clock is empty: run `engine replay init` first")
    return row[0]  # type: ignore[no-any-return]


def advance_replay(
    interval_start: str | date | datetime | None = None,
    interval_end: str | date | datetime | None = None,
    dsn: str | None = None,
    **_: Any,
) -> int:
    """Replay one Berka day for this data interval; returns a return code.

    0 when a day was replayed (or a pending advance from a crashed run is confirmed),
    2 when the interval was already replayed or the staged data is exhausted.
    """
    window = interval(interval_start, interval_end)
    if window is None:
        raise ValueError("advance_replay needs the DAG's data interval (interval_end)")
    start, end = window
    target = target_dsn(dsn)
    with psycopg.connect(target, autocommit=True, application_name="e1.berka") as conn:
        conn.execute(DDL)
        conn.execute("SELECT pg_advisory_lock(hashtext(%s))", (LOCK_KEY,))
        try:
            row = conn.execute(
                "SELECT replay_date, status FROM ctl.replay_interval WHERE interval_start = %s",
                (start,),
            ).fetchone()
            if row is not None and row[1] in ("done", "exhausted"):
                log.info("interval already replayed", extra={"interval": start.isoformat()})
                return int(ReturnCode.NO_NEW_DATA)
            clock = _clock(conn)
            if row is not None:  # pending: a previous attempt died around the advance
                expected: date = row[0]
                if clock >= expected:
                    conn.execute(
                        "UPDATE ctl.replay_interval SET status = 'done', recorded_at = now()"
                        " WHERE interval_start = %s",
                        (start,),
                    )
                    return int(ReturnCode.SUCCESS)
            else:
                conn.execute(
                    "INSERT INTO ctl.replay_interval"
                    " (interval_start, interval_end, replay_date, status)"
                    " VALUES (%s, %s, %s, 'pending')",
                    (start, end, clock.fromordinal(clock.toordinal() + 1)),
                )
            days = replay.advance(target, 1)
            if not days:
                conn.execute(
                    "UPDATE ctl.replay_interval SET status = 'exhausted', replay_date = NULL,"
                    " recorded_at = now() WHERE interval_start = %s",
                    (start,),
                )
                log.info("replay data exhausted", extra={"clock": clock.isoformat()})
                return int(ReturnCode.NO_NEW_DATA)
            conn.execute(
                "UPDATE ctl.replay_interval SET status = 'done', replay_date = %s,"
                " recorded_at = now() WHERE interval_start = %s",
                (days[0], start),
            )
            log.info("replayed one day", extra={"day": days[0].isoformat()})
            return int(ReturnCode.SUCCESS)
        finally:
            conn.execute("SELECT pg_advisory_unlock(hashtext(%s))", (LOCK_KEY,))


def run_p1_engine(dsn: str | None = None, source_dsn: str | None = None, **_: Any) -> int:
    """Run the P1 engine once (``engine run``); returns its return code.

    A failure inside the engine is recorded in ``ctl.run`` and re-raised, so Airflow retries
    the task; a concurrent run holding the pipeline lock returns code 2.
    """
    import e1.p1.engine_steps  # noqa: F401  (registers the P1 gold step with the engine)

    target = target_dsn(dsn)
    result = run_pipeline(load_p1(target), dsn=target, source_dsn=source_dsn)
    log.info(
        "p1 engine finished",
        extra={"run": result.run_id, "code": int(result.return_code), "mode": result.mode},
    )
    return int(result.return_code)
