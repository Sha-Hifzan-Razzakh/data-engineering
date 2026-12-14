"""Offsets-to-sink reconciliation for a streaming job (P4: offset-to-sink reconciliation).

Each micro-batch of ``price_minute`` writes one ``ctl.stream_reconciliation`` row per topic
partition, in the same transaction as its sink rows: the offset range it read and what became
of every message (applied, older than the watermark, duplicate, dead letter), with
``balanced`` false when they don't add up. This check reads that ledger back and flags:

* **unbalanced** batches (messages in ≠ applied + late + duplicate + dead letters);
* **gaps**: offsets between two batches that no batch read (lost messages);
* **overlaps**: offsets read twice (a batch replayed after a crash, or an offset reset under
  a new checkpoint version; harmless because the sink is idempotent, reported for
  information);
* **behind**: the ledger ends before the checkpoint's processed offset (a batch whose rows
  never landed), when a checkpoint is given;
* **sink**: late rows in the ledger vs ``gold.late_price_event`` rows per partition, and
  applied rows vs ``gold.price_trade_seen`` (the latter can only be smaller, as old trades
  are pruned past the watermark).

    python -m streaming.ops.reconcile --job price_minute [--checkpoint dir]

Exit code 1 when anything except overlaps is found, 2 when the job has no ledger rows yet
(nothing to reconcile: run the stream jobs first), else 0. Missing stream tables are created.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
from collections import defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

import psycopg

from streaming.ops.consumer_lag import JOBS, checkpoint_offsets
from streaming.ops.ddl import ensure_tables

log = logging.getLogger("streaming.ops.reconcile")


@dataclass(frozen=True)
class LedgerRow:
    batch_id: int
    topic: str
    partition: int
    start_offset: int
    end_offset: int
    messages_in: int
    applied: int
    late: int
    duplicate: int
    dead: int
    balanced: bool


@dataclass
class PartitionReport:
    topic: str
    partition: int
    first_offset: int | None = None
    last_offset: int | None = None
    batches: int = 0
    messages_in: int = 0
    applied: int = 0
    late: int = 0
    duplicate: int = 0
    dead: int = 0
    unbalanced: list[int] = field(default_factory=list)
    gaps: list[tuple[int, int]] = field(default_factory=list)
    overlaps: list[tuple[int, int]] = field(default_factory=list)
    behind_by: int = 0
    sink_late: int | None = None
    sink_applied: int | None = None

    @property
    def mismatch(self) -> bool:
        late_ok = self.sink_late is None or self.sink_late == self.late
        applied_ok = self.sink_applied is None or self.sink_applied <= self.applied
        return bool(self.unbalanced or self.gaps or self.behind_by or not late_ok or not applied_ok)


def check_ledger(rows: Iterable[LedgerRow]) -> dict[tuple[str, int], PartitionReport]:
    """Pure check of the batch ledger: balance, gaps and overlaps per partition."""
    by_part: dict[tuple[str, int], list[LedgerRow]] = defaultdict(list)
    for r in rows:
        by_part[(r.topic, r.partition)].append(r)
    out: dict[tuple[str, int], PartitionReport] = {}
    for key, items in sorted(by_part.items()):
        items.sort(key=lambda r: (r.start_offset, r.batch_id))
        rep = PartitionReport(topic=key[0], partition=key[1])
        covered: int | None = None
        for r in items:
            rep.batches += 1
            rep.messages_in += r.messages_in
            rep.applied += r.applied
            rep.late += r.late
            rep.duplicate += r.duplicate
            rep.dead += r.dead
            total = r.applied + r.late + r.duplicate + r.dead
            if not r.balanced or total != r.messages_in or r.duplicate < 0:
                rep.unbalanced.append(r.batch_id)
            if covered is not None:
                if r.start_offset > covered:
                    rep.gaps.append((covered, r.start_offset))
                elif r.start_offset < covered:
                    rep.overlaps.append((r.start_offset, min(covered, r.end_offset)))
            covered = r.end_offset if covered is None else max(covered, r.end_offset)
        rep.first_offset = items[0].start_offset
        rep.last_offset = covered
        out[key] = rep
    return out


def apply_checkpoint(
    reports: Mapping[tuple[str, int], PartitionReport], processed: Mapping[tuple[str, int], int]
) -> None:
    """Mark partitions whose ledger ends before the checkpoint's committed offset."""
    for key, offset in processed.items():
        rep = reports.get(key)
        last = rep.last_offset if rep else None
        if rep is not None and last is not None and offset > last:
            rep.behind_by = offset - last


LEDGER_SQL = """
SELECT batch_id, topic, partition, start_offset, end_offset, messages_in, rows_applied,
       rows_skipped_older, rows_duplicate, rows_dlq, balanced
FROM ctl.stream_reconciliation
WHERE job_name = %s OR starts_with(job_name, %s || '@')  -- one ledger per checkpoint version
"""


def load_ledger(conn: psycopg.Connection[Any], job_name: str) -> list[LedgerRow]:
    return [
        LedgerRow(
            batch_id=int(r[0]),
            topic=str(r[1]),
            partition=int(r[2]),
            start_offset=int(r[3]),
            end_offset=int(r[4]),
            messages_in=int(r[5]),
            applied=int(r[6]),
            late=int(r[7]),
            duplicate=int(r[8]),
            dead=int(r[9]),
            balanced=bool(r[10]),
        )
        for r in conn.execute(LEDGER_SQL, (job_name, job_name)).fetchall()
    ]


def apply_sink_counts(
    conn: psycopg.Connection[Any], reports: Mapping[tuple[str, int], PartitionReport]
) -> None:
    """Price stream only: rows actually in the sink tables per partition."""
    late = dict(
        conn.execute(
            "SELECT kafka_partition, count(*) FROM gold.late_price_event GROUP BY 1"
        ).fetchall()
    )
    seen = dict(
        conn.execute(
            "SELECT kafka_partition, count(*) FROM gold.price_trade_seen GROUP BY 1"
        ).fetchall()
    )
    for (_, part), rep in reports.items():
        rep.sink_late = int(late.get(part, 0))
        rep.sink_applied = int(seen.get(part, 0))


def reconcile(
    dsn: str, job_name: str, checkpoint_dir: str | None = None
) -> dict[tuple[str, int], PartitionReport]:
    """Check the job's ledger (and the price sink); an empty dict means no batches yet."""
    with psycopg.connect(dsn) as conn:
        ensure_tables(conn)  # idempotent; a fresh database has no stream tables yet
        reports = check_ledger(load_ledger(conn, job_name))
        if not reports:
            log.warning(
                "no batches in ctl.stream_reconciliation for job %s: run the stream jobs first",
                job_name,
            )
            return reports
        if job_name == "price_minute":
            apply_sink_counts(conn, reports)
    if checkpoint_dir:
        apply_checkpoint(reports, checkpoint_offsets(checkpoint_dir))
    for rep in reports.values():
        level = logging.ERROR if rep.mismatch else logging.INFO
        log.log(level, json.dumps({"check": "reconcile", "job": job_name, **_as_dict(rep)}))
    return reports


def _as_dict(rep: PartitionReport) -> dict[str, Any]:
    body = {k: v for k, v in rep.__dict__.items()}
    body["mismatch"] = rep.mismatch
    return body


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Reconcile consumed offsets with sink rows")
    parser.add_argument("--job", choices=sorted(JOBS), default="price_minute")
    parser.add_argument("--checkpoint", default=None)
    parser.add_argument("--dsn", default=os.environ.get("E1BANK_DSN", ""))
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    if not args.dsn:
        parser.error("--dsn or E1BANK_DSN is required")
    reports = reconcile(args.dsn, args.job, args.checkpoint)
    if not reports:
        return 2
    return 1 if any(r.mismatch for r in reports.values()) else 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())


__all__ = [
    "LedgerRow",
    "PartitionReport",
    "apply_checkpoint",
    "apply_sink_counts",
    "check_ledger",
    "load_ledger",
    "reconcile",
]
