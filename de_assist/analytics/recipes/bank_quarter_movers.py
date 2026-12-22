"""Which banks grew or shrank most, per quarter, from ``bank_quarter``.

* keeps the latest ``quarters`` quarters present in the input;
* ``rank_by_change``: rank of ``assets_qoq_change_pct`` within the quarter, 1 = largest growth;
  ties share the lower rank (1, 2, 2, 4); banks without a change (first quarter) get no rank;
* ``top`` > 0 keeps the ``top`` largest risers and the ``top`` largest fallers per quarter
  (ranked banks only); ``top`` = 0 keeps every bank.

Keyed by ``cert`` (the FDIC certificate number), not ``bank_name``: several US banks share a
name ("First State Bank"), so the name alone is not unique within a quarter.
Scheduled weekly: FDIC publishes quarterly and the load runs weekly.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping
from typing import Any

from pydantic import Field

from de_assist.analytics.recipe import RecipeParams, recipe
from de_assist.analytics.recipes._calc import num, round_to, rows
from de_assist.types import QueryResult

COLUMNS = ("quarter", "cert", "bank_name", "assets_aed", "assets_qoq_change_pct", "rank_by_change")
DAYS_PER_QUARTER = 92


class Params(RecipeParams):
    quarters: int = Field(4, ge=1, le=12, description="latest quarters to keep")
    top: int = Field(25, ge=0, le=1000, description="risers and fallers per quarter; 0 = all")


@recipe(
    name="bank_quarter_movers",
    version="1",
    mart="analytics.bank_quarter_movers",
    # One extra quarter of window: FDIC publishes about two months after the quarter ends.
    inputs={
        "banks": (
            "bank_quarter",
            lambda p: p.query_params(days=DAYS_PER_QUARTER * (p.quarters + 1)),
        )
    },
    key=("quarter", "cert"),
    columns=COLUMNS,
    schedule="weekly",
    params=Params,
    description=(
        "Per quarter: the banks whose total assets (AED) grew or shrank most quarter on quarter"
        " (%), ranked (1 = largest growth); top risers and fallers only unless top = 0."
    ),
)
def bank_quarter_movers(inputs: Mapping[str, QueryResult], params: Params) -> list[dict[str, Any]]:
    by_quarter: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in rows(inputs["banks"]):
        by_quarter[str(r["quarter"]).strip()].append(r)
    out: list[dict[str, Any]] = []
    for quarter in sorted(by_quarter)[-params.quarters :]:
        banks = [
            {
                "quarter": quarter,
                "cert": int(r["cert"]),
                "bank_name": r["bank_name"],
                "assets_aed": round_to(num(r["assets_aed"]), 2),
                "assets_qoq_change_pct": round_to(num(r["assets_qoq_change_pct"]), 2),
                "rank_by_change": None,
            }
            for r in by_quarter[quarter]
        ]
        ranked = sorted(
            (b for b in banks if b["assets_qoq_change_pct"] is not None),
            key=lambda b: (-b["assets_qoq_change_pct"], b["cert"]),
        )
        for i, b in enumerate(ranked):
            same = i > 0 and ranked[i - 1]["assets_qoq_change_pct"] == b["assets_qoq_change_pct"]
            b["rank_by_change"] = ranked[i - 1]["rank_by_change"] if same else i + 1
        if params.top:
            n = len(ranked)
            keep = [b for i, b in enumerate(ranked) if i < params.top or i >= n - params.top]
        else:
            unranked = sorted(
                (b for b in banks if b["assets_qoq_change_pct"] is None), key=lambda b: b["cert"]
            )
            keep = ranked + unranked
        out.extend(keep)
    return out
