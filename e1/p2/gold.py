"""Gold task callables for the ``e1_gold_daily`` DAG (P2 DAG set).

The DAG is scheduled on the assets ``e1/silver/berka`` and ``e1/silver/fx_rate_daily``, so it
runs once both the Berka silver load and the AED rates for the day have landed. It brings the
P1 gold layer up to date: dimensions, then facts (``fact_transaction``, the daily balance and
loan snapshots and ``agg_account_month``), then a gold-against-silver reconciliation.

Every build takes the P1 pipeline's run lock (:func:`de_core.engine.lock.pipeline_lock`), the
same lock ``engine run`` holds, so the gold DAG and the Berka DAG's engine run never write P1
gold at the same time. If the lock is held the task returns code 2 (nothing done) instead of
waiting, and the next asset event retries. The fact build is incremental (``gold.facts_state``),
so it only touches the dates and accounts silver changed since the last gold run.

CFPB, FDIC and DLD gold are built by their own DAGs right after their loads.
"""

from __future__ import annotations

import logging
from datetime import date
from typing import Any

import psycopg

from de_core.engine.lock import pipeline_lock
from de_core.errors import LockNotAcquiredError, ReturnCode
from e1.p2.berka import load_p1
from e1.p2.common import target_dsn

log = logging.getLogger(__name__)


def _as_of(value: str | date | None) -> date | None:
    if value in (None, "", "None"):
        return None
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value)[:10])


def build_dimensions(dsn: str | None = None, as_of: str | date | None = None, **_: Any) -> int:
    """Refresh ``dim_date``, ``dim_district``, ``dim_client`` and ``dim_account`` (SCD Type 1)."""
    from e1.p1.gold_dims import build_dims

    target = target_dsn(dsn)
    loaded = load_p1(target)
    try:
        with pipeline_lock(target, loaded.config.pipeline.id):
            result = build_dims(loaded, dsn=target, as_of=_as_of(as_of))
    except LockNotAcquiredError as exc:
        log.info("gold dims skipped: %s", exc)
        return int(ReturnCode.NO_NEW_DATA)
    log.info("gold dims built", extra={"run": result.run_id, "changed": result.changed})
    return int(ReturnCode.SUCCESS)


def build_facts(dsn: str | None = None, as_of: str | date | None = None, **_: Any) -> int:
    """Bring the P1 facts, snapshots and the monthly aggregate up to date with silver.

    Returns the build's code: 0 changed, 2 nothing new since the last gold run (or the lock is
    held), 3 a missing CZK rate or gold not matching silver (nothing written).
    """
    from e1.p1.gold_facts import build_facts as _build

    target = target_dsn(dsn)
    loaded = load_p1(target)
    try:
        with pipeline_lock(target, loaded.config.pipeline.id):
            result = _build(loaded, dsn=target, as_of=_as_of(as_of))
    except LockNotAcquiredError as exc:
        log.info("gold facts skipped: %s", exc)
        return int(ReturnCode.NO_NEW_DATA)
    log.info(
        "gold facts built",
        extra={"run": result.run_id, "code": int(result.return_code)},
    )
    return int(result.return_code)


def reconcile(dsn: str | None = None, as_of: str | date | None = None, **_: Any) -> int:
    """Gold against silver after the build: 0 when every check matches, else 3.

    Checks transaction rows and CZK totals, and the closing balances on the replay clock
    against ``silver.account`` (:func:`e1.p1.gold_facts.reconcile`).
    """
    from e1.p1.gold_dims import replay_clock
    from e1.p1.gold_facts import reconcile as _reconcile

    with psycopg.connect(target_dsn(dsn), autocommit=True, application_name="e1.gold") as conn:
        clock = _as_of(as_of) or replay_clock(conn)
        if clock is None:
            log.info("no replay clock yet: nothing to reconcile")
            return int(ReturnCode.NO_NEW_DATA)
        checks = _reconcile(conn, clock)
    bad = [c for c in checks if not c.matches]
    for c in checks:
        log.info(
            "reconcile %s",
            c.entity,
            extra={"silver_rows": c.silver_rows, "gold_rows": c.gold_rows, "matches": c.matches},
        )
    if bad:
        log.error("gold does not match silver: %s", ", ".join(c.entity for c in bad))
        return int(ReturnCode.QUALITY_THRESHOLD_BREACHED)
    return int(ReturnCode.SUCCESS)
