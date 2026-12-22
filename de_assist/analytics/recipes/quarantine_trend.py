"""Quarantined rows per pipeline, entity, rule and day, from ``quarantine_by_rule``.

* ``rows``: rows that failed the rule that day (a row failing two rules counts under both);
* ``change_vs_prev_day_pct``: against the same rule on the calendar day before; ``None`` when
  that day has no rows (nothing to compare with) or falls outside the window;
* ``share_of_entity_pct``: the rule's rows over all rule failures of the entity that day.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping
from datetime import date, timedelta
from typing import Any

from pydantic import Field

from de_assist.analytics.recipe import RecipeParams, recipe
from de_assist.analytics.recipes._calc import change_pct, day, num, pct, rows
from de_assist.types import QueryResult

COLUMNS = (
    "pipeline_id",
    "entity",
    "rule",
    "day",
    "rows",
    "change_vs_prev_day_pct",
    "share_of_entity_pct",
)


class Params(RecipeParams):
    days: int = Field(30, ge=1, le=366, description="days back from now (or as_of)")
    pipeline_id: str | None = None
    entity: str | None = None


@recipe(
    name="quarantine_trend",
    version="1",
    mart="analytics.quarantine_trend",
    inputs={
        "quarantine": (
            "quarantine_by_rule",
            lambda p, at: p.query_params(days=p.days, pipeline_id=p.pipeline_id, entity=p.entity),
        )
    },
    key=("pipeline_id", "entity", "rule", "day"),
    columns=COLUMNS,
    schedule="daily",
    params=Params,
    description=(
        "Per pipeline, entity, rule and day: quarantined rows, change vs the day before (%) and"
        " the rule's share of the entity's rule failures that day (%)."
    ),
)
def quarantine_trend(inputs: Mapping[str, QueryResult], params: Params) -> list[dict[str, Any]]:
    counts: dict[tuple[str, str, str, date], int] = defaultdict(int)
    for r in rows(inputs["quarantine"]):
        counts[(r["pipeline_id"], r["entity"], r["rule"], day(r["day"]))] += int(
            num(r["rows"]) or 0
        )
    entity_day: dict[tuple[str, str, date], int] = defaultdict(int)
    for (pipeline_id, entity, _, d), n in counts.items():
        entity_day[(pipeline_id, entity, d)] += n
    out: list[dict[str, Any]] = []
    for (pipeline_id, entity, rule, d), n in sorted(counts.items()):
        prev = counts.get((pipeline_id, entity, rule, d - timedelta(days=1)))
        out.append(
            {
                "pipeline_id": pipeline_id,
                "entity": entity,
                "rule": rule,
                "day": d.isoformat(),
                "rows": n,
                "change_vs_prev_day_pct": change_pct(n, prev),
                "share_of_entity_pct": pct(n, entity_day[(pipeline_id, entity, d)]),
            }
        )
    return out
