"""Params shared by the recipes over ``gold.*`` business aggregates.

Business data is dated by business time (months, quarters), which can be far from wall-clock
time (the Berka replay), so these recipes read the whole history unless ``since`` / ``until``
bound it. The tables are small aggregates (never per account), well under the input limit.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from pydantic import field_validator

from de_assist.analytics.recipe import RecipeParams

#: ``since`` passed when the caller gives none: before any business date in the warehouse.
EARLIEST = datetime(1900, 1, 1, tzinfo=UTC)


class HistoryParams(RecipeParams):
    since: datetime | None = None
    until: datetime | None = None

    @field_validator("since", "until")
    @classmethod
    def _utc_bounds(cls, v: datetime | None) -> datetime | None:
        if v is None:
            return None
        return v.replace(tzinfo=UTC) if v.tzinfo is None else v.astimezone(UTC)

    def history_params(self, **extra: Any) -> dict[str, Any]:
        return self.query_params(since=self.since or EARLIEST, until=self.until, **extra)
