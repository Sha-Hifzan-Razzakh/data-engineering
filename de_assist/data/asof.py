"""Time handling of the query layer: the read window and the ``AsOf`` stamp.

Three kinds of window, chosen per query:

* ``runs``: wall-clock window over run start times. ``until`` defaults to ``as_of`` or now and
  ``since`` to ``until - days``, so "this week" needs no params.
* ``explicit``: only what the caller gave. Gold tables are filtered on business time (month,
  quarter), where "the last 7 days of wall clock" means nothing; quarantine samples show the
  newest rows whatever their age.
* ``none``: the query has no time filter (freshness reports the latest state).
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Any, Literal

from de_assist.types import AsOf

WindowKind = Literal["runs", "explicit", "none"]
#: At most this many run ids are kept on an ``AsOf`` (newest first).
MAX_RUN_IDS = 200


def utc(value: datetime) -> datetime:
    """Timezone-aware UTC; a naive datetime is taken to be UTC already."""
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def business_time(value: Any) -> datetime | None:
    """A business date (month start, quarter end) as midnight UTC; timestamps as UTC."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return utc(value)
    if isinstance(value, date):
        return datetime(value.year, value.month, value.day, tzinfo=UTC)
    raise TypeError(f"not a date or datetime: {value!r}")


@dataclass(frozen=True)
class Window:
    since: datetime | None
    until: datetime | None


def resolve_window(
    kind: WindowKind,
    *,
    since: datetime | None,
    until: datetime | None,
    days: int,
    as_of: datetime | None,
    now: datetime,
) -> Window:
    """The ``[since, until]`` a query reads (both ends inclusive)."""
    if kind == "none":
        return Window(None, None)
    if kind == "explicit":
        return Window(since and utc(since), until and utc(until))
    end = utc(until) if until is not None else utc(as_of) if as_of is not None else utc(now)
    start = utc(since) if since is not None else end - timedelta(days=days)
    return Window(start, end)


def as_of_from_row(analysed_at: datetime, row: Sequence[Any] | None) -> AsOf:
    """``AsOf`` from the ``(data_as_of, business_as_of, run_ids)`` row of an as-of query."""
    if row is None:
        return AsOf(analysed_at=utc(analysed_at))
    data_as_of, business_as_of, run_ids = row
    return AsOf(
        analysed_at=utc(analysed_at),
        data_as_of=None if data_as_of is None else utc(data_as_of),
        business_as_of=business_time(business_as_of),
        run_ids=tuple(int(r) for r in (run_ids or ())[:MAX_RUN_IDS]),
    )
