"""ECB reference rates task callable for the ``e1_ecb_rates`` DAG (P2 DAG set, ADR-013).

Reuses the P1 FX implementation (:mod:`e1.p1.fx`, run through
:func:`e1.p1.gold_dims.load_fx` so every load is an audited ``ctl.run``): one ECB request for
USD and CZK with retries on 429/5xx, AED derived through the 3.6725 USD peg, and every calendar
day in the interval filled, carrying the last published rate over weekends and ECB holidays.

Quality rules:

* X01: a rate of zero or below fails the load with return code 3 (no retry, gate closes).
* X02: after the load every calendar day of the interval has a USD, CZK and AED row; a gap
  returns code 3.
"""

from __future__ import annotations

import logging
import os
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import psycopg

from de_core.config import LoadedConfig, load_config
from de_core.errors import PermanentSourceError, ReturnCode
from e1.p1.fx import CURRENCIES, NonPositiveRateError
from e1.p1.gold_dims import load_fx
from e1.p2.common import REPO, interval, target_dsn

log = logging.getLogger(__name__)

P1_PIPELINE = REPO / "specs" / "E1-uae-bank" / "P1-core-banking-batch" / "pipeline.yaml"
#: The DAG runs on Asia/Dubai time; interval bounds are turned into Dubai calendar days.
LOCAL_TZ = ZoneInfo("Asia/Dubai")
#: Currencies every calendar day must have after a load (X02).
REQUIRED = (*CURRENCIES, "AED")


def load_p1(dsn: str) -> LoadedConfig:
    """The P1 pipeline (it owns ``silver.fx_rate_daily``); ``${E1BANK_DSN}`` falls back to dsn."""
    env = {**os.environ}
    env.setdefault("E1BANK_DSN", dsn)
    return load_config(P1_PIPELINE, env=env)


def interval_days(start: datetime, end: datetime) -> tuple[date, date]:
    """The Dubai calendar days covered by ``[start, end]``: the day ``start`` falls on through
    the day ``end`` falls on. A Friday-to-Monday interval covers the weekend in between."""
    first = start.astimezone(LOCAL_TZ).date()
    last = end.astimezone(LOCAL_TZ).date()
    return (min(first, last), max(first, last))


def missing_days(conn: psycopg.Connection[Any], first: date, last: date) -> dict[str, int]:
    """X02: days in ``[first, last]`` with no row, per required currency."""
    days = (last - first).days + 1
    have = dict(
        conn.execute(
            "SELECT currency, count(*) FROM silver.fx_rate_daily"
            " WHERE rate_date BETWEEN %s AND %s AND currency = ANY(%s) GROUP BY currency",
            (first, last, list(REQUIRED)),
        ).fetchall()
    )
    return {c: days - int(have.get(c, 0)) for c in REQUIRED if int(have.get(c, 0)) != days}


def load_rates(
    interval_start: str | date | datetime | None = None,
    interval_end: str | date | datetime | None = None,
    dsn: str | None = None,
    csv_path: str | Path | None = None,
    **_: Any,
) -> int:
    """Load ECB rates for the data interval; returns a de_core return code.

    0 when rows were added or changed, 2 when the interval was already loaded (rerun),
    3 on a quality failure (X01, X02), 4 on a permanent source error. Transient HTTP errors
    that outlast the retries raise, so Airflow retries the task.
    """
    window = interval(interval_start, interval_end)
    if window is None:
        now = datetime.now(LOCAL_TZ)
        window = (now - timedelta(days=1), now)
    first, last = interval_days(*window)
    target = target_dsn(dsn)
    loaded = load_p1(target)
    try:
        result = load_fx(
            loaded,
            dsn=target,
            start=first,
            end=last,
            csv_path=Path(csv_path) if csv_path else None,
        )
    except NonPositiveRateError as exc:
        log.error("ECB rate rule X01 failed", extra={"error": str(exc)})
        return int(ReturnCode.QUALITY_THRESHOLD_BREACHED)
    except PermanentSourceError as exc:
        log.error("ECB load failed", extra={"error": str(exc)})
        return int(ReturnCode.FAILURE)
    with psycopg.connect(target) as conn:
        gaps = missing_days(conn, first, last)
    if gaps:
        log.error("ECB rate rule X02 failed", extra={"missing_days": gaps})
        return int(ReturnCode.QUALITY_THRESHOLD_BREACHED)
    fx = result.fx
    changed = (fx.inserted + fx.updated) if fx else 0
    log.info(
        "ecb rates loaded",
        extra={
            "run": result.run_id,
            "first": first.isoformat(),
            "last": last.isoformat(),
            "changed": changed,
            "carried_forward": fx.carried_forward if fx else 0,
        },
    )
    return int(ReturnCode.SUCCESS if changed else ReturnCode.NO_NEW_DATA)
