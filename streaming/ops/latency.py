"""Commit-to-sink latency percentiles per stream and rule L01 (P4: latency p95 ≤ 10 s).

Reads ``gold.stream_latency`` (one row per event: source commit or producer receive time →
sink time), computes p50/p95 over a window, and checks L01: warn when the p95 is over the
target in every one of the last 5 one-minute buckets (a sustained breach, not a single slow
batch). One row per check goes to ``ctl.stream_latency_check``.

    python -m streaming.ops.latency --stream price_minute [--window-minutes 5]

Creates the stream tables when they are missing (a fresh database reports 0 events and says
to run the stream jobs first). Exit code 0 always (L01 is a warning); the log line carries
``"sustained": true``.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg

from streaming.ops.ddl import ensure_tables

log = logging.getLogger("streaming.ops.latency")

TARGET_MS = 10_000
SUSTAINED_MINUTES = 5


@dataclass(frozen=True)
class LatencyCheck:
    stream: str
    checked_at: datetime
    window_minutes: int
    events: int
    p50_ms: int | None
    p95_ms: int | None
    target_ms: int
    sustained: bool

    @property
    def breached(self) -> bool:
        return self.p95_ms is not None and self.p95_ms > self.target_ms


def is_sustained(
    bucket_p95: Mapping[datetime, float],
    now: datetime,
    *,
    minutes: int = SUSTAINED_MINUTES,
    target_ms: int = TARGET_MS,
) -> bool:
    """True when each of the last ``minutes`` full one-minute buckets has a p95 over target.

    A minute with no events is not a breach (nothing was slow), so it breaks the streak.
    """
    end = now.astimezone(UTC).replace(second=0, microsecond=0)
    wanted = [end - timedelta(minutes=i) for i in range(1, minutes + 1)]
    normalized = {k.astimezone(UTC): v for k, v in bucket_p95.items()}
    return all(m in normalized and normalized[m] > target_ms for m in wanted)


WINDOW_SQL = """
SELECT count(*),
       percentile_cont(0.5) WITHIN GROUP (ORDER BY latency_ms),
       percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms)
FROM gold.stream_latency
WHERE stream = %s AND sink_ts > %s AND sink_ts <= %s
"""

BUCKETS_SQL = """
SELECT date_trunc('minute', sink_ts) AS minute,
       percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms)
FROM gold.stream_latency
WHERE stream = %s AND sink_ts >= %s AND sink_ts < %s
GROUP BY 1
"""

INSERT = """
INSERT INTO ctl.stream_latency_check
    (checked_at, stream, window_minutes, events, p50_ms, p95_ms, target_ms, breached, sustained)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (checked_at, stream) DO NOTHING
"""


def _ms(value: Any) -> int | None:
    return None if value is None else round(float(value))


def percentiles(
    conn: psycopg.Connection[Any], stream: str, since: datetime, until: datetime
) -> tuple[int, int | None, int | None]:
    row = conn.execute(WINDOW_SQL, (stream, since, until)).fetchone()
    if row is None:
        return 0, None, None
    return int(row[0]), _ms(row[1]), _ms(row[2])


def check(
    conn: psycopg.Connection[Any],
    stream: str,
    *,
    now: datetime | None = None,
    window_minutes: int = SUSTAINED_MINUTES,
    target_ms: int = TARGET_MS,
    record: bool = True,
) -> LatencyCheck:
    """Measure one stream, evaluate L01 and (optionally) record the check."""
    ensure_tables(conn)  # idempotent; a fresh database has no stream tables yet
    now = (now or datetime.now(UTC)).astimezone(UTC)
    events, p50, p95 = percentiles(conn, stream, now - timedelta(minutes=window_minutes), now)
    end = now.replace(second=0, microsecond=0)
    buckets = {
        (m if m.tzinfo else m.replace(tzinfo=UTC)): float(v)
        for m, v in conn.execute(
            BUCKETS_SQL, (stream, end - timedelta(minutes=SUSTAINED_MINUTES), end)
        ).fetchall()
    }
    result = LatencyCheck(
        stream=stream,
        checked_at=now,
        window_minutes=window_minutes,
        events=events,
        p50_ms=p50,
        p95_ms=p95,
        target_ms=target_ms,
        sustained=is_sustained(buckets, now, target_ms=target_ms),
    )
    if record:
        conn.execute(
            INSERT,
            (
                result.checked_at,
                stream,
                window_minutes,
                events,
                p50,
                p95,
                target_ms,
                result.breached,
                result.sustained,
            ),
        )
    line = json.dumps(
        {
            "check": "latency",
            "rule": "L01",
            "stream": stream,
            "events": events,
            "p50_ms": p50,
            "p95_ms": p95,
            "target_ms": target_ms,
            "breached": result.breached,
            "sustained": result.sustained,
        }
    )
    log.log(logging.WARNING if result.sustained else logging.INFO, line)
    if events == 0:
        log.info(
            "no latency events for %s in the last %s minutes; if the stream has never run, "
            "run the stream jobs first",
            stream,
            window_minutes,
        )
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Stream latency percentiles and rule L01")
    parser.add_argument("--stream", action="append", default=None, help="repeatable")
    parser.add_argument("--window-minutes", type=int, default=SUSTAINED_MINUTES)
    parser.add_argument("--target-ms", type=int, default=TARGET_MS)
    parser.add_argument("--dsn", default=os.environ.get("E1BANK_DSN", ""))
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    if not args.dsn:
        parser.error("--dsn or E1BANK_DSN is required")
    with psycopg.connect(args.dsn) as conn:
        for stream in args.stream or ["price_minute", "balance_and_alerts"]:
            check(conn, stream, window_minutes=args.window_minutes, target_ms=args.target_ms)
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())


__all__ = ["SUSTAINED_MINUTES", "TARGET_MS", "LatencyCheck", "check", "is_sustained", "percentiles"]
