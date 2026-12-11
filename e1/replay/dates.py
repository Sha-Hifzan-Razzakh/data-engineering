"""Date handling for Berka: YYMMDD parsing and the 28-year shift."""

from __future__ import annotations

import calendar
from datetime import date

SHIFT_YEARS = 28
"""28 years keeps every date on the same weekday and keeps leap years aligned (1996 -> 2024)."""


def parse_yymmdd(value: str) -> date:
    """Parse a Berka date: ``930101`` or ``931107 00:00:00`` (card issue dates). Century is 19."""
    digits = value.strip()[:6]
    if len(digits) != 6 or not digits.isdigit():
        raise ValueError(f"not a YYMMDD date: {value!r}")
    return date(1900 + int(digits[:2]), int(digits[2:4]), int(digits[4:6]))


def shift(d: date, years: int = SHIFT_YEARS) -> date:
    """Move ``d`` forward by whole years. Raises on 29 February if the target year isn't leap."""
    return d.replace(year=d.year + years)


def add_months(d: date, months: int) -> date:
    """Calendar month arithmetic, clamping the day to the target month's length."""
    index = d.month - 1 + months
    year, month = d.year + index // 12, index % 12 + 1
    return d.replace(year=year, month=month, day=min(d.day, calendar.monthrange(year, month)[1]))


def parse_birth_number(value: str) -> tuple[date, str]:
    """Decode a Berka birth number ``YYMMDD``; women carry month + 50. Returns (date, 'F'|'M')."""
    digits = value.strip().zfill(6)
    month = int(digits[2:4])
    gender = "F" if month > 50 else "M"
    if month > 50:
        month -= 50
    return date(1900 + int(digits[:2]), month, int(digits[4:6])), gender
