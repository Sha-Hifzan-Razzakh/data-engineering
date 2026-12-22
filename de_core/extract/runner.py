"""Extract one HTTP endpoint into bronze and record what happened.

In one transaction: stream the records into the bronze table, fingerprint them and apply
the drift policy against ``ctl.schema_snapshot``, write one ``ctl.api_extract`` row per
HTTP call, and write ``ctl.reconciliation`` rows comparing the API's reported total with
what was landed. A drift failure or any error rolls all of it back.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from datetime import datetime
from itertools import islice
from typing import Any

import psycopg

from de_core.config.models import SchemaDriftPolicy
from de_core.extract.base import BaseSource, Record
from de_core.extract.http_json import CallLog, ExtractStats, HttpJsonSource, params_hash
from de_core.extract.landing import ensure_bronze_table, land_records
from de_core.extract.schema import DriftReport, Fingerprinter, apply_snapshot
from de_core.state.locks import lock_tables


@dataclass(frozen=True)
class ExtractResult:
    """Outcome of one extraction."""

    landed: int
    stats: ExtractStats
    drift: DriftReport

    @property
    def matches_source(self) -> bool | None:
        """Landed plus removed repeats equals the API's total, when it reports one."""
        total = self.stats.source_reported_total
        if total is None:
            return None
        return self.landed + self.stats.duplicates_removed == total


def write_call_logs(
    conn: psycopg.Connection, run_id: int, source: str, calls: list[CallLog]
) -> None:
    """One ``ctl.api_extract`` row per HTTP call."""
    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO ctl.api_extract (run_id, source, endpoint, params_hash, page, "
            "http_status, rows_returned, source_reported_total, retry_count, duration_ms) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            [
                (
                    run_id,
                    source,
                    c.endpoint,
                    c.params_hash,
                    c.page,
                    c.http_status,
                    c.rows_returned,
                    c.source_reported_total,
                    c.retry_count,
                    c.duration_ms,
                )
                for c in calls
            ],
        )


def write_reconciliation(
    conn: psycopg.Connection,
    run_id: int,
    entity: str,
    result: ExtractResult,
    source_layer: str = "api",
) -> None:
    """Write the source row (``api`` or ``file``: reported total) and the ``bronze`` row."""
    total = result.stats.source_reported_total
    sql = (
        "INSERT INTO ctl.reconciliation (run_id, entity, layer, row_count, matches_source) "
        "VALUES (%s, %s, %s, %s, %s) ON CONFLICT (run_id, entity, layer) DO UPDATE "
        "SET row_count = EXCLUDED.row_count, matches_source = EXCLUDED.matches_source, "
        "checked_at = now()"
    )
    if total is not None:
        conn.execute(sql, (run_id, entity, source_layer, total, None))
    conn.execute(sql, (run_id, entity, "bronze", result.landed, result.matches_source))


def _batches(records: Iterator[Record], size: int) -> Iterator[list[Record]]:
    while batch := list(islice(records, size)):
        yield batch


def default_source_ref(source: BaseSource) -> str:
    """``base_url + endpoint + params hash`` for HTTP sources, the class name otherwise."""
    if isinstance(source, HttpJsonSource):
        return f"{source.base_url.rstrip('/')}{source.endpoint}?{params_hash(source.params)[:12]}"
    ref = getattr(source, "source_ref", None)
    return str(ref) if ref else type(source).__name__


def extract_to_bronze(
    conn: psycopg.Connection,
    source: BaseSource,
    *,
    run_id: int,
    source_name: str,
    entity: str,
    bronze_table: str,
    key_fields: Mapping[str, str],
    interval: tuple[datetime, datetime] | None = None,
    drift_policy: SchemaDriftPolicy | None = None,
    batch_size: int = 1000,
    source_ref: str | None = None,
) -> ExtractResult:
    """Read ``source`` into ``bronze_table``; write extract log, snapshot and reconciliation.

    Any :class:`BaseSource` works; sources with a ``stats`` attribute (:class:`ExtractStats`)
    contribute their HTTP call log and reported total.
    """
    ref = source_ref or default_source_ref(source)
    fp = Fingerprinter()

    def tracked() -> Iterator[Record]:
        for record in source.read():
            fp.add(record)
            yield record

    with conn.transaction():
        # ensure_bronze_table's DDL takes a share lock that deadlocks against a parallel
        # interval's COPY, and the schema snapshot is one row per entity: serialise per table.
        lock_tables(conn, [bronze_table])
        ensure_bronze_table(conn, bronze_table, list(key_fields))
        landed = 0
        for batch in _batches(tracked(), batch_size):
            landed += land_records(
                conn,
                bronze_table,
                batch,
                key_fields=key_fields,
                run_id=run_id,
                source_ref=ref,
                interval=interval,
            )
        drift = apply_snapshot(
            conn,
            source_name,
            entity,
            fp.types,
            run_id=run_id,
            records=fp.records,
            policy=drift_policy,
        )
        stats = getattr(source, "stats", None)
        if not isinstance(stats, ExtractStats):
            stats = ExtractStats(records=landed, raw_records=landed)
        result = ExtractResult(landed=landed, stats=stats, drift=drift)
        if stats.calls:
            write_call_logs(conn, run_id, source_name, stats.calls)
        layer = str(getattr(source, "reconciliation_layer", "api"))
        write_reconciliation(conn, run_id, entity, result, layer)
    return result


def summary(result: ExtractResult) -> dict[str, Any]:
    """Counters for logs and task return values."""
    s = result.stats
    return {
        "landed": result.landed,
        "pages": s.pages,
        "http_calls": s.http_calls,
        "retries": s.retries,
        "duplicates_removed": s.duplicates_removed,
        "boundary_conflicts": s.boundary_conflicts,
        "source_reported_total": s.source_reported_total,
        "matches_source": result.matches_source,
        "new_fields": result.drift.new,
    }
