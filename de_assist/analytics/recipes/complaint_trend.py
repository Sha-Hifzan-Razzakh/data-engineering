"""Complaints per product and month, from ``complaint_month``.

* ``timely_pct`` as the input has it, 2 places;
* ``mom_change_pct``: complaints against the calendar month before (``None`` for a gap, the
  first month or zero complaints before);
* ``rolling_3m_avg``: mean complaints of the month and the two before it, 2 places; ``None``
  until three consecutive months are present (a missing month is unknown, not zero).
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping
from datetime import date
from typing import Any

from de_assist.analytics.recipe import recipe
from de_assist.analytics.recipes._business import HistoryParams
from de_assist.analytics.recipes._calc import change_pct, day, month_before, num, round_to, rows
from de_assist.types import QueryResult

COLUMNS = ("product", "month_start", "complaints", "timely_pct", "mom_change_pct", "rolling_3m_avg")


class Params(HistoryParams):
    pass


@recipe(
    name="complaint_trend",
    version="1",
    mart="analytics.complaint_trend",
    inputs={"months": ("complaint_month", lambda p, at: p.history_params())},
    key=("product", "month_start"),
    columns=COLUMNS,
    schedule="daily",
    params=Params,
    description=(
        "Per product and month: complaints, share answered in time (%), month-on-month change"
        " (%) and the 3-month rolling average of complaints."
    ),
)
def complaint_trend(inputs: Mapping[str, QueryResult], params: Params) -> list[dict[str, Any]]:
    series: dict[str, dict[date, dict[str, Any]]] = defaultdict(dict)
    for r in rows(inputs["months"]):
        series[r["product"]][day(r["month_start"])] = r
    out: list[dict[str, Any]] = []
    for product in sorted(series):
        months = series[product]
        for m in sorted(months):
            n = int(num(months[m]["complaints"]) or 0)
            p1 = month_before(m)
            p2 = month_before(p1)
            prev = months.get(p1)
            window = [months[x] for x in (m, p1, p2) if x in months]
            rolling = (
                round_to(sum(int(num(w["complaints"]) or 0) for w in window) / 3, 2)
                if len(window) == 3
                else None
            )
            out.append(
                {
                    "product": product,
                    "month_start": m.isoformat(),
                    "complaints": n,
                    "timely_pct": round_to(num(months[m]["timely_pct"]), 2),
                    "mom_change_pct": change_pct(
                        n, None if prev is None else num(prev["complaints"])
                    ),
                    "rolling_3m_avg": rolling,
                }
            )
    return out
