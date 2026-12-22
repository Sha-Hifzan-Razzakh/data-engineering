"""Is each entity's data fresh enough? From ``freshness``.

* ``lag_hours``: hours from the last succeeded run of the entity to the reference time (the
  ``as_of`` param, else the hour the input was read in), 2 places, never below 0;
* ``sla_hours``: ``sla_overrides[pipeline_id]`` or ``sla_hours`` (26 h: a daily load plus two
  hours of slack; FDIC loads weekly, so 170 h);
* ``breached``: lag above the SLA, or no succeeded run at all.

The result depends on when it is computed, so the recipe is ``time_sensitive``: a stored result
is reused only within the same hour.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from pydantic import Field

from de_assist.analytics.recipe import RecipeParams, recipe
from de_assist.analytics.recipes._calc import iso_ts, reference_time, round_to, rows, ts
from de_assist.types import QueryResult

COLUMNS = ("pipeline_id", "entity", "last_success_at", "lag_hours", "sla_hours", "breached")
DEFAULT_SLA_HOURS = 26.0
#: Pipelines that do not load daily.
SLA_OVERRIDES: dict[str, float] = {"e1_p2_fdic": 170.0}


class Params(RecipeParams):
    pipeline_id: str | None = None
    entity: str | None = None
    sla_hours: float = Field(DEFAULT_SLA_HOURS, gt=0, le=10_000)
    sla_overrides: dict[str, float] = Field(default_factory=lambda: dict(SLA_OVERRIDES))


@recipe(
    name="freshness_sla",
    version="1",
    mart="analytics.freshness_sla",
    inputs={
        "watermarks": (
            "freshness",
            lambda p, at: p.query_params(pipeline_id=p.pipeline_id, entity=p.entity),
        )
    },
    key=("pipeline_id", "entity"),
    columns=COLUMNS,
    schedule="daily",
    params=Params,
    time_sensitive=True,
    description=(
        "Per pipeline and entity: last succeeded load, hours since then, the SLA in hours"
        " (26 by default, 170 for weekly FDIC) and whether it is breached."
    ),
)
def freshness_sla(inputs: Mapping[str, QueryResult], params: Params) -> list[dict[str, Any]]:
    at = reference_time(params, inputs["watermarks"])
    out: list[dict[str, Any]] = []
    for r in sorted(rows(inputs["watermarks"]), key=lambda r: (r["pipeline_id"], r["entity"])):
        last = ts(r["last_success_at"])
        sla = params.sla_overrides.get(r["pipeline_id"], params.sla_hours)
        lag = None if last is None else round_to(max(0.0, (at - last).total_seconds() / 3600), 2)
        out.append(
            {
                "pipeline_id": r["pipeline_id"],
                "entity": r["entity"],
                "last_success_at": iso_ts(last),
                "lag_hours": lag,
                "sla_hours": round_to(sla, 2),
                "breached": lag is None or lag > sla,
            }
        )
    return out
