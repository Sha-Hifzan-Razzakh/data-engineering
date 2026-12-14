"""Replication slot guard (P4 production features).

A logical replication slot pins WAL on the Postgres server until its consumer (Debezium)
confirms it. A stopped connector therefore fills the disk. This guard samples every logical
slot, classifies retained WAL against thresholds, records the sample in ctl.replication_slot
and returns a non-zero exit code when any slot is critical, so a scheduler can alert.
``max_slot_wal_keep_size`` in docker-compose.yml is the hard backstop (the server invalidates
the slot); these thresholds warn well before that.

    python -m streaming.slot_guard [--dsn ...] [--warn-mb 512] [--critical-mb 1536]
"""

from __future__ import annotations

import argparse
import logging
import os
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path

log = logging.getLogger("streaming.slot_guard")
DDL = Path(__file__).parent / "sql" / "ctl_stream.sql"
MB = 1024 * 1024

SLOTS_SQL = """
SELECT slot_name,
       active,
       COALESCE(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn), 0)::bigint
           AS retained_wal_bytes,
       confirmed_flush_lsn::text AS confirmed_flush_lsn
FROM pg_replication_slots
WHERE slot_type = 'logical'
ORDER BY slot_name
"""

INSERT_SQL = """
INSERT INTO ctl.replication_slot
    (sampled_at, slot_name, active, retained_wal_bytes, confirmed_flush_lsn, level)
VALUES (%s, %s, %s, %s, %s::pg_lsn, %s)
ON CONFLICT (sampled_at, slot_name) DO NOTHING
"""


class Level(StrEnum):
    OK = "ok"
    WARN = "warn"
    CRITICAL = "critical"


@dataclass(frozen=True)
class Thresholds:
    warn_bytes: int = 512 * MB
    critical_bytes: int = 1536 * MB
    inactive_is_warn: bool = True

    def __post_init__(self) -> None:
        if not 0 < self.warn_bytes < self.critical_bytes:
            raise ValueError("thresholds must satisfy 0 < warn < critical")


@dataclass(frozen=True)
class SlotSample:
    slot_name: str
    active: bool
    retained_wal_bytes: int
    confirmed_flush_lsn: str | None


@dataclass(frozen=True)
class SlotStatus:
    sample: SlotSample
    level: Level
    reason: str


def classify(sample: SlotSample, thresholds: Thresholds) -> SlotStatus:
    """Classify one slot: retained WAL first, then an idle consumer."""
    size = sample.retained_wal_bytes
    if size >= thresholds.critical_bytes:
        return SlotStatus(sample, Level.CRITICAL, f"retains {size // MB} MB of WAL")
    if size >= thresholds.warn_bytes:
        return SlotStatus(sample, Level.WARN, f"retains {size // MB} MB of WAL")
    if not sample.active and thresholds.inactive_is_warn:
        return SlotStatus(sample, Level.WARN, "no connected consumer")
    return SlotStatus(sample, Level.OK, "healthy")


def evaluate(samples: Iterable[SlotSample], thresholds: Thresholds) -> list[SlotStatus]:
    return [classify(s, thresholds) for s in samples]


def worst(statuses: Sequence[SlotStatus]) -> Level:
    order = [Level.OK, Level.WARN, Level.CRITICAL]
    return max((s.level for s in statuses), key=order.index, default=Level.OK)


def run(dsn: str, thresholds: Thresholds, record: bool = True) -> list[SlotStatus]:
    """Sample slots, record them in ctl.replication_slot and log each status."""
    import psycopg

    sampled_at = datetime.now(UTC)
    with psycopg.connect(dsn) as conn:
        rows = conn.execute(SLOTS_SQL).fetchall()
        statuses = evaluate(
            (SlotSample(str(r[0]), bool(r[1]), int(r[2]), r[3]) for r in rows), thresholds
        )
        if record:
            conn.execute(DDL.read_text())
            with conn.cursor() as cur:
                cur.executemany(
                    INSERT_SQL,
                    [
                        (
                            sampled_at,
                            s.sample.slot_name,
                            s.sample.active,
                            s.sample.retained_wal_bytes,
                            s.sample.confirmed_flush_lsn,
                            s.level.value,
                        )
                        for s in statuses
                    ],
                )
        conn.commit()
    for s in statuses:
        level = logging.ERROR if s.level is Level.CRITICAL else logging.WARNING
        if s.level is Level.OK:
            level = logging.INFO
        log.log(level, "slot %s %s: %s", s.sample.slot_name, s.level.value, s.reason)
    return statuses


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Check logical replication slots")
    parser.add_argument("--dsn", default=os.environ.get("E1BANK_DSN", ""))
    parser.add_argument("--warn-mb", type=int, default=512)
    parser.add_argument("--critical-mb", type=int, default=1536)
    parser.add_argument("--no-record", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    if not args.dsn:
        parser.error("--dsn or E1BANK_DSN is required")
    thresholds = Thresholds(args.warn_mb * MB, args.critical_mb * MB)
    statuses = run(args.dsn, thresholds, record=not args.no_record)
    return 2 if worst(statuses) is Level.CRITICAL else 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
