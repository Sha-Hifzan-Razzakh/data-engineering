"""Do the layers still add up? Per pipeline and entity, from ``reconciliation``.

Only checks that compared against the source count (``matches_source`` not null).

* ``runs_checked``: runs with at least one such check of the entity;
* ``mismatches``: runs where any layer did not match the source;
* ``mismatch_rate``: mismatches / runs_checked, 0-100 (``None`` with no checked run);
* ``last_mismatch_run_id``: the newest run with a mismatch.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping
from typing import Any

from pydantic import Field

from de_assist.analytics.recipe import RecipeParams, recipe
from de_assist.analytics.recipes._calc import pct, rows
from de_assist.types import QueryResult

COLUMNS = (
    "pipeline_id",
    "entity",
    "runs_checked",
    "mismatches",
    "mismatch_rate",
    "last_mismatch_run_id",
)


class Params(RecipeParams):
    days: int = Field(30, ge=1, le=366, description="days back from now (or as_of)")
    pipeline_id: str | None = None
    entity: str | None = None


@recipe(
    name="reconciliation_health",
    version="1",
    mart="analytics.reconciliation_health",
    inputs={
        "checks": (
            "reconciliation",
            lambda p, at: p.query_params(days=p.days, pipeline_id=p.pipeline_id, entity=p.entity),
        )
    },
    key=("pipeline_id", "entity"),
    columns=COLUMNS,
    schedule="daily",
    params=Params,
    description=(
        "Per pipeline and entity: runs whose layer counts were checked against the source,"
        " runs with a mismatch, the mismatch rate (%) and the newest mismatching run."
    ),
)
def reconciliation_health(
    inputs: Mapping[str, QueryResult], params: Params
) -> list[dict[str, Any]]:
    checked: dict[tuple[str, str], set[int]] = defaultdict(set)
    bad: dict[tuple[str, str], set[int]] = defaultdict(set)
    for r in rows(inputs["checks"]):
        k = (r["pipeline_id"], r["entity"])
        checked.setdefault(k, set())
        if r["matches_source"] is None:
            continue
        checked[k].add(int(r["run_id"]))
        if r["matches_source"] is False:
            bad[k].add(int(r["run_id"]))
    out: list[dict[str, Any]] = []
    for (pipeline_id, entity), runs in sorted(checked.items()):
        mismatched = bad.get((pipeline_id, entity), set())
        out.append(
            {
                "pipeline_id": pipeline_id,
                "entity": entity,
                "runs_checked": len(runs),
                "mismatches": len(mismatched),
                "mismatch_rate": pct(len(mismatched), len(runs)),
                "last_mismatch_run_id": max(mismatched) if mismatched else None,
            }
        )
    return out
