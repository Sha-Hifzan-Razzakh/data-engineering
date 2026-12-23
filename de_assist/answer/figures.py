"""Figure check (SPEC 7.4): no number in an answer may come from the model.

Every figure a claim prints must equal a cell of a row it cites (D or M), or appear in a passage
it cites (S). "Equal" means: the cell rounded to the figure's own printed precision is the
figure, so "91.7%" is supported by a cell of 91.67, while "91.67" is not supported by 91.7.
Percentages compare to the cell as it is (recipes store 0-100), money and counts likewise;
``K`` / ``M`` / ``bn`` scale the figure. A figure printed without a sign also matches a negative
cell, because prose carries the sign in words ("fell 3.2%").

What is not a figure: dates and times (``2026-12-18``, ``18 Dec 2026``, ``06:00``, ISO
timestamps, ``2026Q3``), labels (``D1``) and identifiers glued to letters (``P1``,
``e1_berka_daily``). A run id written as "run 123" is a figure and must match a ``run_id`` cell.

Only the rows the model was shown (``prompt_rows``) count: a match in a row it never saw would be
a coincidence, not support. Item ``params`` ("the last 7 days") and ``row_count`` are rendered in
the evidence block too, so they count as cells.

Ported from policy-intel ``trace._figures`` / ``output_checks`` (text only); here the check
reads table cells and reports where each figure was found.
"""

from __future__ import annotations

import math
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from typing import Any

from de_assist.answer.prompts import DEFAULT_PROMPT_ROWS
from de_assist.types import Claim, Evidence, MartResult, QueryResult

_MONTH = (
    r"(?:Jan(?:uary)?|Feb(?:ruary)?|Mar(?:ch)?|Apr(?:il)?|May|June?|July?|Aug(?:ust)?"
    r"|Sep(?:t(?:ember)?)?|Oct(?:ober)?|Nov(?:ember)?|Dec(?:ember)?)\.?"
)
_DATES = [
    # ISO dates and timestamps, year-month
    r"\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:?\d{2})?)?",
    r"\b\d{4}-\d{2}\b(?!-)",
    r"\b\d{4}/\d{1,2}/\d{1,2}\b",
    r"\b\d{1,2}/\d{1,2}/\d{2,4}\b",
    # clock times, with an optional am/pm and zone
    r"\b\d{1,2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:\s?[AaPp]\.?[Mm]\.?)?(?:\s?(?:UTC|GMT|GST))?",
    # 18 Dec 2026, 18th December, Dec 18, 2026, December 2026
    rf"\b\d{{1,2}}(?:st|nd|rd|th)?\s+{_MONTH}(?:,?\s+\d{{4}})?(?![\w])",
    rf"\b{_MONTH}\s+\d{{1,2}}(?:st|nd|rd|th)?(?:,?\s+\d{{4}})?(?![\w])",
    rf"\b{_MONTH}\s+\d{{4}}\b",
    # quarters and fiscal years: Q3 2026, 2026 Q3, 2026-Q3, FY2026
    r"\bQ[1-4][\s-]*\d{4}\b",
    r"\b\d{4}[\s-]*Q[1-4]\b",
    r"\bFY\s?\d{2,4}\b",
    # a bare year after a time preposition: "in 2026", "since 2025"
    r"\b(?:in|since|during|until|before|after|year)\s+(?:19|20)\d{2}\b(?![-/.]\d)",
]
_DATE = re.compile("|".join(f"(?:{p})" for p in _DATES), re.IGNORECASE)
_LABEL = re.compile(r"\[\s*[DMS]\d+(?:\s*[,;]\s*[DMS]\d+)*\s*\]")
_MULTIPLIERS = {
    "k": 1_000,
    "thousand": 1_000,
    "m": 1_000_000,
    "mn": 1_000_000,
    "million": 1_000_000,
    "b": 1_000_000_000,
    "bn": 1_000_000_000,
    "billion": 1_000_000_000,
}
_FIGURE = re.compile(
    r"""
    (?<![\w.])
    (?:(?:AED|USD|US\$|\$)\s?)?
    (?P<sign>[-\u2212\u2013+])?
    (?:(?:AED|USD|\$)\s?)?
    (?P<num>\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d+(?:\.\d+)?)
    (?:\s?(?P<mult>K|M|B|bn|mn|thousand|million|billion)(?!\w))?
    (?P<pct>\s?(?:%|percent(?!\w)|per\ cent(?!\w)|pct(?!\w)))?
    (?:\s?(?:AED|USD)(?!\w))?
    (?!\w|[.,]\d)
    """,
    re.VERBOSE,
)
_NUMERIC = re.compile(r"\s*[-+]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][-+]?\d+)?\s*")


@dataclass(frozen=True)
class Figure:
    """One number as printed in a text."""

    text: str
    """As printed: ``AED 1,234.50``, ``-3.2%``."""
    value: Decimal
    """Signed, without separators and before the multiplier."""
    decimals: int
    percent: bool = False
    multiplier: int = 1
    signed: bool = False
    """A sign was printed (``-3.2``, ``+3.2``), so the sign must match."""

    @property
    def norm(self) -> str:
        """The figure in the form issues and reports use: ``1234.50``, ``12.5%``, ``3.2M``."""
        mult = {1: "", 1_000: "K", 1_000_000: "M", 1_000_000_000: "B"}[self.multiplier]
        return f"{self.value}{mult}{'%' if self.percent else ''}"


def _mask_dates(text: str) -> str:
    """Dates, times and labels blanked out, keeping offsets."""
    text = _DATE.sub(lambda m: " " * len(m[0]), text)
    return _LABEL.sub(lambda m: " " * len(m[0]), text)


def extract_figures(text: str) -> list[Figure]:
    """Every figure in ``text``, in order (dates, times, labels and identifiers excluded)."""
    out: list[Figure] = []
    masked = _mask_dates(text or "")
    for m in _FIGURE.finditer(masked):
        num = m["num"].replace(",", "")
        value = Decimal(num)
        sign = m["sign"]
        if sign and sign != "+":
            value = -value
        mult = _MULTIPLIERS[m["mult"].lower()] if m["mult"] else 1
        decimals = len(num.split(".")[1]) if "." in num else 0
        out.append(
            Figure(
                text=text[m.start() : m.end()].strip(),
                value=value,
                decimals=decimals,
                percent=bool(m["pct"]),
                multiplier=mult,
                signed=bool(sign),
            )
        )
    return out


def numeric(value: Any) -> Decimal | None:
    """A cell as a number, or None (text, dates, booleans, NaN). Numeric strings count: the
    executor's ``jsonable`` writes exact ``numeric`` values as strings."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return Decimal(value)
    if isinstance(value, float):
        return None if math.isnan(value) or math.isinf(value) else Decimal(str(value))
    if isinstance(value, Decimal):
        return value if value.is_finite() else None
    if isinstance(value, str) and _NUMERIC.fullmatch(value):
        try:
            return Decimal(value.strip())
        except InvalidOperation:
            return None
    return None


def matches(figure: Figure, value: Decimal) -> bool:
    """Whether ``value`` (a cell or a passage number) supports ``figure``."""
    scaled = value if figure.multiplier == 1 else value / figure.multiplier
    try:
        rounded = scaled.quantize(Decimal(1).scaleb(-figure.decimals), rounding=ROUND_HALF_UP)
    except InvalidOperation:
        return False
    if figure.signed:
        return rounded == figure.value
    return abs(rounded) == abs(figure.value)


@dataclass(frozen=True)
class FigureCheck:
    """One figure of one claim (``claim=None``: the answer text) and where it was found."""

    figure: str
    norm: str
    claim: int | None
    found_in: Mapping[str, Any] | None
    """``{"label": "D1", "row": 0, "column": "success_rate"}`` (row is 0-based in ``rows``);
    ``row`` is None for params, ``row_count`` and passages."""
    found_elsewhere: str | None = None
    """Not in the cited evidence, but in this other label: a wrong citation, not a made-up
    number."""

    @property
    def supported(self) -> bool:
        return self.found_in is not None

    def as_dict(self) -> dict[str, Any]:
        return {
            "figure": self.figure,
            "norm": self.norm,
            "claim": self.claim,
            "supported": self.supported,
            "found_in": dict(self.found_in) if self.found_in is not None else None,
            "found_elsewhere": self.found_elsewhere,
        }


def _table_cells(
    result: QueryResult | MartResult, prompt_rows: int
) -> Iterable[tuple[int | None, str, Any]]:
    for i, row in enumerate(result.rows[: max(prompt_rows, 0)]):
        for col, value in zip(result.columns, row, strict=False):
            yield i, col, value
    for key, value in sorted(result.params.items()):
        yield None, f"params.{key}", value
    yield None, "row_count", result.row_count


def locate(figure: Figure, ev: Evidence, *, prompt_rows: int) -> dict[str, Any] | None:
    """Where in one evidence item the figure is, or None."""
    result = ev.query if ev.query is not None else ev.mart
    if result is not None:
        for row, column, value in _table_cells(result, prompt_rows):
            number = numeric(value)
            if number is not None and matches(figure, number):
                return {"label": ev.label, "row": row, "column": column}
        return None
    if ev.doc is not None:
        for f in extract_figures(ev.doc.text):
            if (f.percent == figure.percent or not f.percent) and matches(
                figure, f.value * f.multiplier
            ):
                return {"label": ev.label, "row": None, "column": None}
    return None


def _check(
    figure: Figure,
    claim: int | None,
    cited: Sequence[str],
    by_label: Mapping[str, Evidence],
    prompt_rows: int,
) -> FigureCheck:
    for label in cited:
        ev = by_label.get(label)
        found = locate(figure, ev, prompt_rows=prompt_rows) if ev is not None else None
        if found is not None:
            return FigureCheck(figure.text, figure.norm, claim, found)
    elsewhere = next(
        (
            label
            for label, ev in by_label.items()
            if label not in cited and locate(figure, ev, prompt_rows=prompt_rows) is not None
        ),
        None,
    )
    return FigureCheck(figure.text, figure.norm, claim, None, elsewhere)


@dataclass(frozen=True)
class FigureReport:
    checks: tuple[FigureCheck, ...]
    claims: tuple[Claim, ...]
    """The claims with ``unsupported_figure:<n>`` issues added where a figure failed."""

    @property
    def ok(self) -> bool:
        return all(c.supported for c in self.checks)

    @property
    def unsupported(self) -> tuple[FigureCheck, ...]:
        return tuple(c for c in self.checks if not c.supported)

    def as_dicts(self) -> list[dict[str, Any]]:
        return [c.as_dict() for c in self.checks]


def check_figures(
    claims: Sequence[Claim],
    evidence: Sequence[Evidence],
    *,
    answer_text: str | None = None,
    used_labels: Sequence[str] = (),
    prompt_rows: int = DEFAULT_PROMPT_ROWS,
) -> FigureReport:
    """Check every figure of every claim against the claim's own sources. Figures of
    ``answer_text`` that no claim prints are checked against ``used_labels``: a number may not
    slip into the answer by leaving it out of the claims."""
    by_label = {ev.label: ev for ev in evidence}
    checks: list[FigureCheck] = []
    out_claims: list[Claim] = []
    seen: set[str] = set()
    for i, claim in enumerate(claims):
        issues = list(claim.issues)
        for figure in extract_figures(claim.text):
            seen.add(figure.norm.lstrip("-"))
            check = _check(figure, i, claim.sources, by_label, prompt_rows)
            checks.append(check)
            issue = f"unsupported_figure:{figure.norm}"
            if not check.supported and issue not in issues:
                issues.append(issue)
        out_claims.append(replace(claim, issues=tuple(issues)))
    if answer_text:
        for figure in extract_figures(answer_text):
            key = figure.norm.lstrip("-")
            if key in seen:
                continue
            seen.add(key)
            checks.append(_check(figure, None, used_labels, by_label, prompt_rows))
    return FigureReport(tuple(checks), tuple(out_claims))
