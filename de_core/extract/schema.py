"""Response schema fingerprints and drift tracking in ``ctl.schema_snapshot``.

A fingerprint maps every JSON path seen in a run's records to its JSON type
(``company.name`` -> ``string``, ``tags[]`` -> ``array``). Comparing it with the stored
snapshot gives three kinds of drift, handled by the pipeline's ``schema_drift`` policy:

* new field: a path never seen before (``new_nullable_column`` policy, default warn)
* missing field: a known path absent from every record of a non-empty run
* retyped field: a known path whose non-null type changed (``dropped_or_retyped`` policy)
"""

from __future__ import annotations

import logging
import warnings
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

import psycopg

from de_core.config.models import SchemaDriftPolicy
from de_core.errors import SchemaDriftError

logger = logging.getLogger(__name__)

JSON_TYPES = ("string", "number", "boolean", "object", "array", "null")


class SchemaDriftWarning(UserWarning):
    """A source response changed shape in a way the policy only warns about."""


def json_type(value: Any) -> str:
    """JSON type name of a decoded value."""
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int | float):
        return "number"
    if isinstance(value, str):
        return "string"
    if isinstance(value, Mapping):
        return "object"
    if isinstance(value, list | tuple):
        return "array"
    return "string"


class Fingerprinter:
    """Accumulates the paths and types of records as they stream past."""

    def __init__(self) -> None:
        self.types: dict[str, str] = {}
        self.records = 0

    def _see(self, path: str, kind: str) -> None:
        current = self.types.get(path)
        if current is None or (current == "null" and kind != "null"):
            self.types[path] = kind

    def _walk(self, value: Mapping[str, Any], prefix: str) -> None:
        for key, item in value.items():
            path = f"{prefix}{key}"
            kind = json_type(item)
            self._see(path, kind)
            if kind == "object":
                self._walk(item, f"{path}.")
            elif kind == "array":
                for element in item:
                    if isinstance(element, Mapping):
                        self._walk(element, f"{path}[].")

    def add(self, record: Mapping[str, Any]) -> None:
        self.records += 1
        self._walk(record, "")


def fingerprint(records: Iterable[Mapping[str, Any]]) -> dict[str, str]:
    """Path -> JSON type for a batch of records (non-null types win over null)."""
    fp = Fingerprinter()
    for record in records:
        fp.add(record)
    return fp.types


@dataclass
class DriftReport:
    """What changed against the stored snapshot."""

    baseline: bool = False
    new: list[str] = field(default_factory=list)
    missing: list[str] = field(default_factory=list)
    retyped: dict[str, tuple[str, str]] = field(default_factory=dict)

    @property
    def drifted(self) -> bool:
        return bool(self.new or self.missing or self.retyped)


def compare(
    stored: Mapping[str, tuple[str, str]], seen: Mapping[str, str], records: int
) -> DriftReport:
    """Compare ``seen`` (path -> type) with ``stored`` (path -> (type, status))."""
    if not stored:
        return DriftReport(baseline=True)
    report = DriftReport()
    report.new = sorted(p for p in seen if p not in stored)
    if records:
        report.missing = sorted(
            p for p, (_, status) in stored.items() if p not in seen and status != "missing"
        )
    for path, kind in seen.items():
        if path in stored:
            old = stored[path][0]
            if old != kind and "null" not in (old, kind):
                report.retyped[path] = (old, kind)
    return report


def apply_snapshot(
    conn: psycopg.Connection,
    source: str,
    entity: str,
    seen: Mapping[str, str],
    *,
    run_id: int,
    records: int,
    policy: SchemaDriftPolicy | None = None,
) -> DriftReport:
    """Compare ``seen`` with ``ctl.schema_snapshot``, apply the policy, then update the snapshot.

    Raises ``SchemaDriftError`` when the policy says ``fail``; the caller's transaction then
    rolls back the snapshot update together with the landed rows.
    """
    pol = policy or SchemaDriftPolicy()
    rows = conn.execute(
        "SELECT field_name, json_type_seen, status FROM ctl.schema_snapshot "
        "WHERE source = %s AND entity = %s",
        (source, entity),
    ).fetchall()
    stored = {r[0]: (r[1], r[2]) for r in rows}
    report = compare(stored, seen, records)
    _enforce(report, pol, source, entity)

    for path, kind in seen.items():
        if path not in stored:
            status = "expected" if report.baseline else "new"
            conn.execute(
                "INSERT INTO ctl.schema_snapshot (source, entity, field_name, json_type_seen, "
                "first_seen_run_id, last_seen_run_id, status) VALUES (%s, %s, %s, %s, %s, %s, %s)",
                (source, entity, path, kind, run_id, run_id, status),
            )
        else:
            new_type = kind if kind != "null" else stored[path][0]
            # Backfill intervals can land out of run order: keep first <= last either way.
            conn.execute(
                "UPDATE ctl.schema_snapshot SET json_type_seen = %s,"
                " first_seen_run_id = LEAST(first_seen_run_id, %s),"
                " last_seen_run_id = GREATEST(last_seen_run_id, %s),"
                " status = 'expected' WHERE source = %s AND entity = %s AND field_name = %s",
                (new_type, run_id, run_id, source, entity, path),
            )
    for path in report.missing:
        conn.execute(
            "UPDATE ctl.schema_snapshot SET status = 'missing' "
            "WHERE source = %s AND entity = %s AND field_name = %s",
            (source, entity, path),
        )
    return report


def _enforce(report: DriftReport, policy: SchemaDriftPolicy, source: str, entity: str) -> None:
    where = f"{source}/{entity}"
    if report.new and policy.new_nullable_column != "ignore":
        message = f"{where}: new response fields {report.new}"
        if policy.new_nullable_column == "fail":
            raise SchemaDriftError(message)
        logger.warning(message, extra={"drift": "new", "fields": report.new})
        warnings.warn(message, SchemaDriftWarning, stacklevel=3)
    broken = report.missing + [f"{p} ({a}->{b})" for p, (a, b) in report.retyped.items()]
    if broken:
        message = f"{where}: missing or retyped response fields {broken}"
        if policy.dropped_or_retyped == "fail":
            raise SchemaDriftError(message)
        logger.warning(message, extra={"drift": "missing_or_retyped", "fields": broken})
        warnings.warn(message, SchemaDriftWarning, stacklevel=3)
