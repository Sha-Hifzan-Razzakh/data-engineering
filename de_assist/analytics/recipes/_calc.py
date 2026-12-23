"""Small, pure helpers the recipes share: parsing input cells, rounding, percentiles.

Rounding is half-up on the decimal reading of the value (``2.675`` -> ``2.68``), not Python's
binary round-half-even, so the stored figure is the one a person would write down and the one
the answer's figure check finds.
"""

from __future__ import annotations

import math
from collections.abc import Sequence
from datetime import UTC, date, datetime
from decimal import ROUND_HALF_UP, Decimal
from typing import Any

from de_assist.analytics.recipe import RecipeParams
from de_assist.types import QueryResult


def rows(result: QueryResult) -> list[dict[str, Any]]:
    """The result's rows as dicts keyed by its columns."""
    return [dict(zip(result.columns, r, strict=True)) for r in result.rows]


def ts(value: Any) -> datetime | None:
    """An ISO timestamp cell as an aware UTC datetime (naive values are taken as UTC)."""
    if value is None or value == "":
        return None
    dt = value if isinstance(value, datetime) else datetime.fromisoformat(str(value))
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)


def day(value: Any) -> date:
    """An ISO date cell (or the UTC date of a timestamp cell)."""
    if isinstance(value, datetime):
        return value.astimezone(UTC).date() if value.tzinfo else value.date()
    if isinstance(value, date):
        return value
    text = str(value)
    if len(text) > 10:
        parsed = ts(text)
        assert parsed is not None
        return parsed.date()
    return date.fromisoformat(text)


def iso_ts(value: datetime | None) -> str | None:
    return None if value is None else value.astimezone(UTC).isoformat()


def num(value: Any) -> float | None:
    if value is None or value == "":
        return None
    return float(value)


def round_to(value: float | None, places: int) -> float | None:
    """Half-up rounding to ``places`` decimals; ``None``, NaN and infinities stay ``None``."""
    if value is None or math.isnan(value) or math.isinf(value):
        return None
    q = Decimal(1).scaleb(-places)
    return float(Decimal(str(value)).quantize(q, rounding=ROUND_HALF_UP))


def pct(part: float | None, whole: float | None) -> float | None:
    """``part / whole`` as a 0-100 percentage, 2 places; ``None`` when ``whole`` is 0 or missing."""
    if part is None or whole is None or whole == 0:
        return None
    return round_to(part / whole * 100, 2)


def change_pct(current: float | None, previous: float | None) -> float | None:
    """Change from ``previous`` to ``current`` in percent of ``|previous|``, 2 places.

    Dividing by the absolute value keeps the sign meaning "went up / went down" even when the
    previous value is negative. ``None`` when there is no previous value or it is zero.
    """
    if current is None or previous is None or previous == 0:
        return None
    return round_to((current - previous) / abs(previous) * 100, 2)


def percentile(values: Sequence[float], q: float) -> float | None:
    """Percentile by linear interpolation between closest ranks (numpy's default, Excel's
    PERCENTILE.INC): position ``(n - 1) * q`` in the sorted values. ``None`` for no values."""
    if not 0 <= q <= 1:
        raise ValueError(f"q must be in [0, 1]: {q}")
    xs = sorted(values)
    if not xs:
        return None
    pos = (len(xs) - 1) * q
    lo, hi = math.floor(pos), math.ceil(pos)
    return xs[lo] + (xs[hi] - xs[lo]) * (pos - lo)


def month_before(d: date) -> date:
    """First day of the month before ``d``'s month."""
    return date(d.year - 1, 12, 1) if d.month == 1 else date(d.year, d.month - 1, 1)


def floor_hour(value: datetime) -> datetime:
    return value.astimezone(UTC).replace(minute=0, second=0, microsecond=0)


def reference_time(params: RecipeParams, result: QueryResult) -> datetime:
    """The "now" a time-based recipe measures against, without reading the clock.

    ``params.as_of`` when the question is about the past; otherwise the hour the input was read
    in (``analysed_at`` floored to the hour; the fingerprint of time-sensitive recipes holds the
    same hour, so a reused result is never measured against a different time).
    """
    return params.as_of if params.as_of is not None else floor_hour(result.as_of.analysed_at)
