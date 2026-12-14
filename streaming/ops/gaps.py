"""Persist Coinbase ``sequence_num`` gaps to ``ctl.coinbase_sequence_gap``.

The producer (PR-27) detects gaps per websocket connection and only logs them. This sink
wrapper keeps that behaviour (it forwards every call) and also queues each gap, writing the
queue to Postgres on the producer's ``poll`` and ``flush`` calls, so a gap is recorded
within one frame of being detected and before the producer exits. A failed write keeps the
queue for the next poll: the feed never stops because Postgres is down.

    python -m streaming.ops.gaps            # the producer with Kafka + gap recording
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
from collections.abc import Callable, Iterable, Sequence
from contextlib import AbstractContextManager
from datetime import datetime
from pathlib import Path
from typing import Any

import psycopg

from streaming.coinbase.messages import Rejection, TradeRecord
from streaming.coinbase.sequence import Gap
from streaming.coinbase.sink import TradeSink
from streaming.ops.ddl import ensure_tables

log = logging.getLogger("streaming.ops.gaps")

Connect = Callable[[str], AbstractContextManager[psycopg.Connection[Any]]]

INSERT = """
INSERT INTO ctl.coinbase_sequence_gap (connection_id, expected, received, missing, detected_at)
VALUES (%s, %s, %s, %s, %s)
ON CONFLICT (connection_id, expected) DO NOTHING
"""


def gap_rows(gaps: Iterable[Gap]) -> list[tuple[str, int, int, int, datetime]]:
    return [(g.connection_id, g.expected, g.received, g.missing, g.detected_at) for g in gaps]


def record_gaps(conn: psycopg.Connection[Any], gaps: Sequence[Gap]) -> int:
    with conn.cursor() as cur:
        cur.executemany(INSERT, gap_rows(gaps))
    return len(gaps)


def _connect(dsn: str) -> AbstractContextManager[psycopg.Connection[Any]]:
    return psycopg.connect(dsn)


class GapRecordingSink:
    """A ``TradeSink`` that forwards to ``inner`` and records gaps in Postgres."""

    def __init__(self, inner: TradeSink, dsn: str, *, connect: Connect = _connect) -> None:
        self.inner = inner
        self.dsn = dsn
        self._connect = connect
        self.pending: list[Gap] = []
        self.recorded = 0
        self.write_failures = 0
        self._tables_ready = False

    def trade(self, record: TradeRecord) -> None:
        self.inner.trade(record)

    def reject(self, rejection: Rejection) -> None:
        self.inner.reject(rejection)

    def gap(self, gap: Gap) -> None:
        self.inner.gap(gap)
        self.pending.append(gap)

    def _write_pending(self) -> None:
        if not self.pending:
            return
        batch = list(self.pending)
        try:
            with self._connect(self.dsn) as conn:
                if not self._tables_ready:
                    ensure_tables(conn)
                    self._tables_ready = True
                record_gaps(conn, batch)
        except psycopg.Error as exc:
            self.write_failures += 1
            log.error("could not record %d sequence gaps: %s", len(batch), exc)
            return
        del self.pending[: len(batch)]
        self.recorded += len(batch)

    def poll(self) -> None:
        self.inner.poll()
        self._write_pending()

    def flush(self, timeout: float) -> int:
        remaining = self.inner.flush(timeout)
        self._write_pending()
        return remaining


async def run_producer(config_path: Path, dsn: str) -> int:
    from streaming.coinbase.config import load_config
    from streaming.coinbase.producer import CoinbaseProducer
    from streaming.coinbase.sink import KafkaSink

    config = load_config(config_path)
    sink = GapRecordingSink(KafkaSink(config.kafka), dsn)
    producer = CoinbaseProducer(config, sink)
    producer.install_signal_handlers(asyncio.get_running_loop())
    await producer.run()
    return 0


def main(argv: list[str] | None = None) -> int:
    from streaming.coinbase.config import DEFAULT_CONFIG
    from streaming.coinbase.logs import setup_logging

    parser = argparse.ArgumentParser(description="Coinbase producer with gap recording")
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    parser.add_argument("--dsn", default=os.environ.get("E1BANK_DSN", ""))
    args = parser.parse_args(argv)
    setup_logging()
    if not args.dsn:
        parser.error("--dsn or E1BANK_DSN is required")
    return asyncio.run(run_producer(args.config, args.dsn))


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())


__all__ = ["GapRecordingSink", "gap_rows", "record_gaps", "run_producer"]
