"""Run reliability per pipeline per day, from ``run_list``.

* ``day`` is the UTC date the run started; runs still ``running`` are left out (no outcome yet).
* ``runs`` counts finished runs (succeeded + failed + skipped).
* ``success_rate`` = succeeded / (succeeded + failed), 0-100: a run skipped because another one
  held the pipeline lock is neither a success nor a failure. ``None`` when nothing ran.
* ``p50_duration_s`` / ``p95_duration_s`` are over succeeded runs only (a failed run stops early
  and a skipped one does no work, so they would make good runs look faster).
* ``rows_written`` / ``rows_quarantined`` sum every finished run of the day.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping
from typing import Any

from pydantic import Field

from de_assist.analytics.recipe import RecipeParams, recipe
from de_assist.analytics.recipes._calc import day, num, pct, percentile, round_to, rows
from de_assist.types import QueryResult

COLUMNS = (
    "pipeline_id",
    "day",
    "runs",
    "succeeded",
    "failed",
    "skipped",
    "success_rate",
    "p50_duration_s",
    "p95_duration_s",
    "rows_written",
    "rows_quarantined",
)
FINISHED = ("succeeded", "failed", "skipped")


class Params(RecipeParams):
    days: int = Field(30, ge=1, le=366, description="days back from now (or as_of)")
    pipeline_id: str | None = None


@recipe(
    name="run_reliability_daily",
    version="1",
    mart="analytics.run_reliability_daily",
    inputs={
        "runs": ("run_list", lambda p, at: p.query_params(days=p.days, pipeline_id=p.pipeline_id))
    },
    key=("pipeline_id", "day"),
    columns=COLUMNS,
    schedule="daily",
    params=Params,
    description=(
        "Per pipeline per day: finished runs, succeeded/failed/skipped, success rate (%, skipped"
        " runs excluded), p50/p95 duration of succeeded runs (s), rows written and quarantined."
    ),
)
def run_reliability_daily(
    inputs: Mapping[str, QueryResult], params: Params
) -> list[dict[str, Any]]:
    groups: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for r in rows(inputs["runs"]):
        if r["status"] in FINISHED:
            groups[(r["pipeline_id"], day(r["started_at"]).isoformat())].append(r)
    out: list[dict[str, Any]] = []
    for (pipeline_id, d), runs in sorted(groups.items()):
        n = {s: sum(1 for r in runs if r["status"] == s) for s in FINISHED}
        durations = [
            float(r["duration_s"])
            for r in runs
            if r["status"] == "succeeded" and r["duration_s"] is not None
        ]
        out.append(
            {
                "pipeline_id": pipeline_id,
                "day": d,
                "runs": len(runs),
                "succeeded": n["succeeded"],
                "failed": n["failed"],
                "skipped": n["skipped"],
                "success_rate": pct(n["succeeded"], n["succeeded"] + n["failed"]),
                "p50_duration_s": round_to(percentile(durations, 0.5), 1),
                "p95_duration_s": round_to(percentile(durations, 0.95), 1),
                "rows_written": int(sum(num(r["rows_written"]) or 0 for r in runs)),
                "rows_quarantined": int(sum(num(r["rows_quarantined"]) or 0 for r in runs)),
            }
        )
    return out
