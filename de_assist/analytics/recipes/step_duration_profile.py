"""Where run time goes: per pipeline and step, from ``step_durations``.

A step that runs once per entity is summed within a run first, so ``p50_s`` is "time this step
takes in a run". Only succeeded step rows count (a failed step's time is not its normal cost).

* ``runs``: runs in which the step succeeded;
* ``p50_s`` / ``p95_s`` / ``max_s``: of the per-run step time, seconds, 1 place;
* ``share_of_run_pct``: the step's total time over the total duration of the same runs (runs
  without a known duration are left out of both); can pass 100 when entities run in parallel.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping
from typing import Any

from pydantic import Field

from de_assist.analytics.recipe import RecipeParams, recipe
from de_assist.analytics.recipes._calc import num, pct, percentile, round_to, rows
from de_assist.types import QueryResult

COLUMNS = ("pipeline_id", "step", "runs", "p50_s", "p95_s", "max_s", "share_of_run_pct")


class Params(RecipeParams):
    days: int = Field(30, ge=1, le=366, description="days back from now (or as_of)")
    pipeline_id: str | None = None


@recipe(
    name="step_duration_profile",
    version="1",
    mart="analytics.step_duration_profile",
    inputs={
        "steps": (
            "step_durations",
            lambda p, at: p.query_params(days=p.days, pipeline_id=p.pipeline_id),
        )
    },
    key=("pipeline_id", "step"),
    columns=COLUMNS,
    schedule="daily",
    params=Params,
    description=(
        "Per pipeline and step: runs, p50/p95/max of the step's time per run (s) and its share"
        " of total run time (%). Use it to find the slow step."
    ),
)
def step_duration_profile(
    inputs: Mapping[str, QueryResult], params: Params
) -> list[dict[str, Any]]:
    per_run: dict[tuple[str, str], dict[int, float]] = defaultdict(lambda: defaultdict(float))
    run_duration: dict[int, float | None] = {}
    for r in rows(inputs["steps"]):
        if r["status"] != "succeeded" or r["duration_s"] is None:
            continue
        run_id = int(r["run_id"])
        per_run[(r["pipeline_id"], r["step"])][run_id] += float(r["duration_s"])
        run_duration[run_id] = num(r["run_duration_s"])
    out: list[dict[str, Any]] = []
    for (pipeline_id, step), by_run in sorted(per_run.items()):
        times = list(by_run.values())
        timed = [rid for rid in by_run if run_duration.get(rid) is not None]
        step_total = sum(by_run[rid] for rid in timed)
        run_total = sum(run_duration[rid] or 0.0 for rid in timed)
        out.append(
            {
                "pipeline_id": pipeline_id,
                "step": step,
                "runs": len(by_run),
                "p50_s": round_to(percentile(times, 0.5), 1),
                "p95_s": round_to(percentile(times, 0.95), 1),
                "max_s": round_to(max(times), 1),
                "share_of_run_pct": pct(step_total, run_total) if timed else None,
            }
        )
    return out
