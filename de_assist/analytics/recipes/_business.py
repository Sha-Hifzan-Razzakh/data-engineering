"""Params shared by the recipes over ``gold.*`` business aggregates.

The gold queries filter business time (the month or quarter) only through explicit ``since`` /
``until`` and ignore ``days``; without them they return the whole history. The monthly
aggregates are small (one row per month, or per product and month: a few thousand rows over all
history, never per account), so these recipes read all of it unless ``since`` / ``until`` bound
it. Business time (the Berka replay) can be far from wall-clock time, so a window relative to
now would be wrong for them.
"""

from __future__ import annotations

from datetime import date
from typing import Any

from de_assist.analytics.recipe import RecipeParams


class HistoryParams(RecipeParams):
    since: date | None = None
    """First month to read (by ``month_start``); default: all history."""
    until: date | None = None
    """Last month to read; default: all history."""

    def history_params(self, **extra: Any) -> dict[str, Any]:
        return self.query_params(
            since=None if self.since is None else self.since.isoformat(),
            until=None if self.until is None else self.until.isoformat(),
            **extra,
        )
