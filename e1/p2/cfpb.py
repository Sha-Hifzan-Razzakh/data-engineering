"""CFPB complaints task callables for the ``e1_cfpb_daily`` and gold DAGs.

``load_complaints`` runs the ``complaint`` entity of the CFPB pipeline: ``mode="api"`` re-pulls
the 30 days before the data interval end from the search API (daily DAG); ``mode="bulk"``
loads the full CSV extract (first load, run once by hand or from a manual DAG run).
``build_gold`` refreshes ``gold.fact_complaint`` and ``gold.agg_complaint_month``.
Both return a de_core return code (0-4) for the DAG factory's quality gate.
"""

from __future__ import annotations

import logging
from datetime import date, datetime
from typing import Any, Literal

from de_core.db import connect
from de_core.pipeline import build_gold as build_gold_tables
from de_core.pipeline import run_entity
from e1.p2.common import interval, load_pipeline, target_dsn

log = logging.getLogger(__name__)

SOURCE = "cfpb"
ENTITY = "complaint"


def load_complaints(
    mode: Literal["api", "bulk"] = "api",
    interval_start: str | date | datetime | None = None,
    interval_end: str | date | datetime | None = None,
    dsn: str | None = None,
    **_: Any,
) -> int:
    """CFPB complaints into bronze and silver; returns the run's return code."""
    loaded = load_pipeline(SOURCE)
    window = interval(interval_start, interval_end)
    with connect(target_dsn(dsn), autocommit=True) as conn:
        result = run_entity(conn, loaded, ENTITY, mode=mode, interval=window)
    log.info(
        "cfpb load finished",
        extra={
            "run": result.run_id,
            "code": int(result.return_code),
            "landed": result.landed,
            "merged": result.merged,
            "quarantined": result.quarantined,
        },
    )
    return int(result.return_code)


def build_gold(dsn: str | None = None, **_: Any) -> int:
    """Refresh the CFPB gold tables from changed silver rows; returns the return code."""
    loaded = load_pipeline(SOURCE)
    with connect(target_dsn(dsn), autocommit=True) as conn:
        run_id, code = build_gold_tables(conn, loaded)
    log.info("cfpb gold finished", extra={"run": run_id, "code": int(code)})
    return int(code)
