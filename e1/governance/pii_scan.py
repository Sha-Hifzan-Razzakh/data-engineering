"""Regex-based PII scanning and tag-drift checks (P6 control G04 and tag drift).

The scanner samples a column's values and counts rows matching each detector. A column whose
catalog classification is not ``pii`` but whose match rate passes the threshold is reported
as ``untagged_pii``; a free-text column that should be scrubbed (for example CFPB narratives)
reports ``residual_pii`` on any match. CFPB's ``XXXX`` placeholders contain no digits or
addresses, so they never match.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from typing import Literal

from e1.catalog.columns import TABLES
from e1.catalog.model import Table

Finding = Literal["ok", "untagged_pii", "residual_pii"]
DriftKind = Literal["unknown_table", "unknown_column", "missing_column", "tag_mismatch"]


def luhn_valid(digits: str) -> bool:
    """Luhn checksum over a string of digits."""
    total = 0
    for i, ch in enumerate(reversed(digits)):
        n = int(ch)
        if i % 2 == 1:
            n *= 2
            if n > 9:
                n -= 9
        total += n
    return total % 10 == 0


def iban_valid(candidate: str) -> bool:
    """ISO 13616 mod-97 check."""
    s = re.sub(r"\s+", "", candidate).upper()
    if not re.fullmatch(r"[A-Z]{2}\d{2}[A-Z0-9]{11,30}", s):
        return False
    rearranged = s[4:] + s[:4]
    number = "".join(str(int(ch, 36)) for ch in rearranged)
    return int(number) % 97 == 1


def _digits(text: str) -> str:
    return re.sub(r"\D", "", text)


@dataclass(frozen=True)
class Detector:
    """One PII pattern, optionally with a checksum that a regex match must also pass."""

    name: str
    pattern: re.Pattern[str]
    validate: Callable[[str], bool] | None = None

    def matches(self, text: str) -> bool:
        for m in self.pattern.finditer(text):
            if self.validate is None or self.validate(m.group(0)):
                return True
        return False


EMAIL = Detector("email", re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b"))

# UAE numbers: +971 / 00971 / 0, then a mobile prefix 5x and 7 digits, or a landline area
# code 2-9 and 7 digits; separators may be spaces or dashes. Plus generic E.164.
PHONE = Detector(
    "phone",
    re.compile(
        r"(?<![\w+])(?:"
        r"(?:\+971|00971|0)[\s-]?5\d[\s-]?\d{3}[\s-]?\d{4}"
        r"|(?:\+971|00971|0)[\s-]?[2-9][\s-]?\d{3}[\s-]?\d{4}"
        r"|\+\d{1,3}[\s-]?\d{2,4}[\s-]?\d{3,4}[\s-]?\d{3,4}"
        r")(?!\w)"
    ),
)

IBAN = Detector(
    "iban", re.compile(r"\b[A-Z]{2}\d{2}(?:\s?[A-Z0-9]{4}){2,7}\s?[A-Z0-9]{1,4}\b"), iban_valid
)

# Emirates ID: 784-YYYY-NNNNNNN-C (15 digits starting with 784), dashes optional.
EMIRATES_ID = Detector("emirates_id", re.compile(r"\b784-?\d{4}-?\d{7}-?\d\b"))

# Card-like numbers: 13-19 digits with optional single spaces or dashes, Luhn-valid.
CARD_NUMBER = Detector(
    "card_number",
    re.compile(r"(?<!\d)(?:\d[ -]?){12,18}\d(?!\d)"),
    lambda m: 13 <= len(_digits(m)) <= 19 and luhn_valid(_digits(m)),
)


def _birth_number_valid(m: str) -> bool:
    mm, dd = int(m[2:4]), int(m[4:6])
    return (1 <= mm <= 12 or 51 <= mm <= 62) and 1 <= dd <= 31


# Berka birth numbers (YYMMDD, women month + 50). Opt-in: six-digit codes are common.
BIRTH_NUMBER = Detector("birth_number", re.compile(r"(?<!\d)\d{6}(?!\d)"), _birth_number_valid)

DEFAULT_DETECTORS: tuple[Detector, ...] = (EMAIL, PHONE, IBAN, EMIRATES_ID, CARD_NUMBER)


@dataclass(frozen=True)
class DetectorResult:
    detector: str
    sample_rows: int
    match_rows: int

    @property
    def match_rate(self) -> float:
        return self.match_rows / self.sample_rows if self.sample_rows else 0.0


@dataclass(frozen=True)
class ColumnScan:
    """Result for one column: one row per detector in gov.pii_scan_result."""

    table_full_name: str
    column_name: str
    current_classification: str | None
    results: tuple[DetectorResult, ...]
    finding: Finding
    flagged_detectors: tuple[str, ...] = field(default=())


def scan_values(
    values: Iterable[str | None], detectors: Iterable[Detector] = DEFAULT_DETECTORS
) -> tuple[DetectorResult, ...]:
    """Count sampled rows matching each detector (null and empty rows count as sampled)."""
    dets = tuple(detectors)
    counts = dict.fromkeys((d.name for d in dets), 0)
    sampled = 0
    for value in values:
        sampled += 1
        if not value:
            continue
        for d in dets:
            if d.matches(value):
                counts[d.name] += 1
    return tuple(DetectorResult(d.name, sampled, counts[d.name]) for d in dets)


def scan_column(
    table_full_name: str,
    column_name: str,
    values: Iterable[str | None],
    classification: str | None,
    *,
    threshold: float = 0.05,
    scrubbed: bool = False,
    detectors: Iterable[Detector] = DEFAULT_DETECTORS,
) -> ColumnScan:
    """Scan one column and classify the finding.

    scrubbed: the column is free text that must hold no PII; any match is residual_pii.
    """
    results = scan_values(values, detectors)
    if scrubbed:
        flagged = tuple(r.detector for r in results if r.match_rows > 0)
        finding: Finding = "residual_pii" if flagged else "ok"
    elif classification != "pii":
        flagged = tuple(r.detector for r in results if r.match_rate >= threshold)
        finding = "untagged_pii" if flagged else "ok"
    else:
        flagged, finding = (), "ok"
    return ColumnScan(table_full_name, column_name, classification, results, finding, flagged)


@dataclass(frozen=True)
class DriftItem:
    kind: DriftKind
    table: str
    column: str | None
    detail: str


def tag_drift(
    live_columns: Iterable[tuple[str, str]],
    live_tags: Mapping[tuple[str, str], str] | None = None,
    tables: Iterable[Table] = TABLES,
    schemas: tuple[str, ...] = ("silver", "gold"),
) -> list[DriftItem]:
    """Compare the live columns (and their classification tags) with the catalog.

    live_columns: (schema.table, column) pairs from information_schema.columns.
    live_tags: (schema.table, column) -> classification tag value from column_tags.
    Every live column must be in the catalog; every catalog column must exist live; the
    live classification tag must equal the catalog classification.
    """
    catalog = {t.fqn: {c.name: c.classification for c in t.columns} for t in tables}
    live: dict[str, set[str]] = {}
    for fqn, col in live_columns:
        if fqn.split(".", 1)[0] in schemas:
            live.setdefault(fqn, set()).add(col)
    out: list[DriftItem] = []
    for fqn in sorted(live):
        if fqn not in catalog:
            out.append(DriftItem("unknown_table", fqn, None, "table is not in the catalog"))
            continue
        for col in sorted(live[fqn] - catalog[fqn].keys()):
            out.append(DriftItem("unknown_column", fqn, col, "column is not in the catalog"))
    for fqn, cols in catalog.items():
        if fqn not in live:
            continue
        for col in sorted(cols.keys() - live[fqn]):
            out.append(DriftItem("missing_column", fqn, col, "catalog column not found live"))
        for col, expected in sorted(cols.items()):
            if live_tags is None or col not in live[fqn]:
                continue
            actual = live_tags.get((fqn, col))
            if actual != expected:
                out.append(
                    DriftItem(
                        "tag_mismatch",
                        fqn,
                        col,
                        f"classification tag is {actual!r}, catalog says {expected!r}",
                    )
                )
    return out


BLOCKING_DRIFT: frozenset[str] = frozenset({"unknown_table", "unknown_column", "tag_mismatch"})


def drift_blocks(items: Iterable[DriftItem]) -> bool:
    """True when the drift must fail the governance job."""
    return any(i.kind in BLOCKING_DRIFT for i in items)
