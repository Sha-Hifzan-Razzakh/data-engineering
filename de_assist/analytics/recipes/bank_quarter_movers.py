"""Which banks grew or shrank most, per quarter, from ``bank_quarter``.

* reads a bounded window of business time: from ``since`` when given, else from the first day
  of the quarter ``quarters`` quarters before the reference quarter (the quarter of ``until``,
  else of ``as_of``, else of the time the run started). That is ``quarters + 1`` quarters, one
  more than kept because FDIC publishes about two months after a quarter ends. The gold query
  ignores ``days``, and all US banks over all quarters would pass the input row limit
  (about 4,500 banks a quarter: 9 quarters at most stay under 50,000 rows);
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
from datetime import date, datetime
from typing import Any

from pydantic import Field

from de_assist.analytics.recipe import RecipeParams, recipe
from de_assist.analytics.recipes._calc import num, round_to, rows
from de_assist.types import QueryResult

COLUMNS = ("quarter", "cert", "bank_name", "assets_aed", "assets_qoq_change_pct", "rank_by_change")


class Params(RecipeParams):
    quarters: int = Field(4, ge=1, le=8, description="latest quarters to keep")
    top: int = Field(25, ge=0, le=1000, description="risers and fallers per quarter; 0 = all")
    since: date | None = Field(None, description="read quarters ending on or after this date")
    until: date | None = Field(None, description="read quarters starting on or before this date")


def quarter_start(d: date, back: int = 0) -> date:
    """First day of the quarter ``back`` quarters before ``d``'s quarter."""
    index = d.year * 4 + (d.month - 1) // 3 - back
    return date(index // 4, index % 4 * 3 + 1, 1)


def window(params: Params, at: datetime) -> dict[str, Any]:
    """The bank_quarter params: always an explicit ``since`` (a date), so the read is bounded."""
    ref = params.until if params.until is not None else at.date()
    since = params.since if params.since is not None else quarter_start(ref, params.quarters)
    return params.query_params(
        since=since.isoformat(),
        until=None if params.until is None else params.until.isoformat(),
    )


@recipe(
    name="bank_quarter_movers",
    version="1",
    mart="analytics.bank_quarter_movers",
    inputs={"banks": ("bank_quarter", window)},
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
