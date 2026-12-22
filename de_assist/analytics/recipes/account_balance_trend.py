"""AED balances month by month, from ``account_month`` (totals over all accounts).

* money columns in AED, 2 places;
* ``mom_change_pct``: closing balance against the calendar month before, in percent of the
  previous balance; ``None`` for the first month, a gap, or a previous balance of zero.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import date
from typing import Any

from de_assist.analytics.recipe import recipe
from de_assist.analytics.recipes._business import HistoryParams
from de_assist.analytics.recipes._calc import change_pct, day, month_before, num, round_to, rows
from de_assist.types import QueryResult

COLUMNS = (
    "month_start",
    "accounts",
    "closing_balance_aed",
    "mom_change_pct",
    "avg_daily_balance_aed",
    "credits_aed",
    "debits_aed",
)


class Params(HistoryParams):
    pass


@recipe(
    name="account_balance_trend",
    version="1",
    mart="analytics.account_balance_trend",
    inputs={"months": ("account_month", lambda p, at: p.history_params())},
    key=("month_start",),
    columns=COLUMNS,
    schedule="daily",
    params=Params,
    description=(
        "Per month: accounts, closing balance (AED) and its month-on-month change (%), average"
        " daily balance, credits and debits (AED), over all accounts."
    ),
)
def account_balance_trend(
    inputs: Mapping[str, QueryResult], params: Params
) -> list[dict[str, Any]]:
    by_month: dict[date, dict[str, Any]] = {
        day(r["month_start"]): r for r in rows(inputs["months"])
    }
    out: list[dict[str, Any]] = []
    for m in sorted(by_month):
        r = by_month[m]
        prev = by_month.get(month_before(m))
        closing = num(r["closing_balance_aed"])
        out.append(
            {
                "month_start": m.isoformat(),
                "accounts": None if r["accounts"] is None else int(r["accounts"]),
                "closing_balance_aed": round_to(closing, 2),
                "mom_change_pct": change_pct(
                    closing, None if prev is None else num(prev["closing_balance_aed"])
                ),
                "avg_daily_balance_aed": round_to(num(r["avg_daily_balance_aed"]), 2),
                "credits_aed": round_to(num(r["credits_aed"]), 2),
                "debits_aed": round_to(num(r["debits_aed"]), 2),
            }
        )
    return out
