"""Consumer lag per streaming job: checkpoint offsets vs Kafka end offsets → ``ctl.consumer_lag``.

A Structured Streaming query keeps its progress in the checkpoint, not in a consumer group,
so lag is read from there: ``offsets/<n>`` holds the end offsets (next offset to read) of
batch ``n`` and ``commits/<n>`` marks that batch as done. Processed offsets are those of the
latest committed batch; a partition the checkpoint has not reached yet counts from the
partition's start. Lag = Kafka end offset - processed offset.

    python -m streaming.ops.consumer_lag --job price_minute
    python -m streaming.ops.consumer_lag --job balance_and_alerts --checkpoint /path/v1
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import uuid
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import psycopg

from streaming.ops.ddl import ensure_tables

log = logging.getLogger("streaming.ops.consumer_lag")

TopicPartition = tuple[str, int]


@dataclass(frozen=True)
class StreamJob:
    """A streaming job whose lag is watched: its topic and checkpoint location."""

    name: str
    topic: str
    version_env: str
    default_version: str = "v1"

    def checkpoint_dir(self, root: str | None = None, version: str | None = None) -> str:
        base = root or os.environ.get("E1_CHECKPOINT_ROOT", "checkpoints")
        ver = version or os.environ.get(self.version_env, self.default_version)
        return f"{base.rstrip('/')}/{self.name}/{ver}"


JOBS: dict[str, StreamJob] = {
    "price_minute": StreamJob(
        "price_minute", "market.coinbase.trades", "E1_PRICE_CHECKPOINT_VERSION"
    ),
    "balance_and_alerts": StreamJob(
        "balance_and_alerts", "e1bank.events.account", "E1_ALERTS_CHECKPOINT_VERSION"
    ),
}


@dataclass(frozen=True)
class LagSample:
    job_name: str
    topic: str
    partition: int
    processed_offset: int
    end_offset: int

    @property
    def lag(self) -> int:
        return max(0, self.end_offset - self.processed_offset)


def _batch_ids(directory: Path) -> list[int]:
    if not directory.is_dir():
        return []
    return sorted(int(p.name) for p in directory.iterdir() if p.name.isdigit())


def parse_offsets_file(text: str) -> dict[TopicPartition, int]:
    """Kafka source offsets from a checkpoint ``offsets/<n>`` file.

    Line 1 is the log version (``v1``), line 2 the batch metadata, then one line per source:
    ``{"topic": {"0": 12, "1": 5}}`` (or ``-`` for a source with no offsets yet).
    """
    out: dict[TopicPartition, int] = {}
    for line in text.splitlines()[2:]:
        line = line.strip()
        if not line or line == "-":
            continue
        data = json.loads(line)
        if not isinstance(data, dict):
            continue
        for topic, parts in data.items():
            if isinstance(parts, dict):
                for part, offset in parts.items():
                    out[(str(topic), int(part))] = int(offset)
    return out


def checkpoint_offsets(checkpoint_dir: str | Path) -> dict[TopicPartition, int]:
    """End offsets of the latest *committed* batch (empty if nothing is committed yet)."""
    root = Path(checkpoint_dir)
    committed = set(_batch_ids(root / "commits"))
    for batch_id in reversed(_batch_ids(root / "offsets")):
        if batch_id in committed:
            return parse_offsets_file((root / "offsets" / str(batch_id)).read_text("utf-8"))
    return {}


def kafka_offsets(
    bootstrap: str, topic: str, timeout_s: float = 30.0
) -> dict[int, tuple[int, int]]:
    """``partition -> (low, high)`` watermark offsets of one topic."""
    from confluent_kafka import Consumer
    from confluent_kafka import TopicPartition as KafkaTP

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"e1-lag-{uuid.uuid4()}",
            "enable.auto.commit": False,
        }
    )
    try:
        meta = consumer.list_topics(topic, timeout=timeout_s)
        partitions = sorted(meta.topics[topic].partitions)
        return {
            p: tuple(  # type: ignore[misc]
                int(x) for x in consumer.get_watermark_offsets(KafkaTP(topic, p), timeout=timeout_s)
            )
            for p in partitions
        }
    finally:
        consumer.close()


def compute_lag(
    job_name: str,
    topic: str,
    processed: Mapping[TopicPartition, int],
    kafka: Mapping[int, tuple[int, int]],
) -> list[LagSample]:
    """One sample per Kafka partition; partitions the job hasn't read count from ``low``."""
    return [
        LagSample(
            job_name=job_name,
            topic=topic,
            partition=part,
            processed_offset=processed.get((topic, part), low),
            end_offset=high,
        )
        for part, (low, high) in sorted(kafka.items())
    ]


INSERT = """
INSERT INTO ctl.consumer_lag
    (sampled_at, job_name, topic, partition, processed_offset, end_offset, lag)
VALUES (%s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (sampled_at, job_name, topic, partition) DO NOTHING
"""


def record(
    conn: psycopg.Connection[Any], samples: Iterable[LagSample], sampled_at: datetime
) -> int:
    rows = [
        (sampled_at, s.job_name, s.topic, s.partition, s.processed_offset, s.end_offset, s.lag)
        for s in samples
    ]
    with conn.cursor() as cur:
        cur.executemany(INSERT, rows)
    return len(rows)


def sample(
    dsn: str,
    job: StreamJob,
    bootstrap: str,
    checkpoint_dir: str | None = None,
    *,
    now: datetime | None = None,
) -> list[LagSample]:
    """Measure and record the lag of one job; returns the samples."""
    processed = checkpoint_offsets(checkpoint_dir or job.checkpoint_dir())
    samples = compute_lag(job.name, job.topic, processed, kafka_offsets(bootstrap, job.topic))
    with psycopg.connect(dsn) as conn:
        ensure_tables(conn)
        record(conn, samples, now or datetime.now(UTC))
    total = sum(s.lag for s in samples)
    log.info(
        json.dumps(
            {
                "check": "consumer_lag",
                "job": job.name,
                "topic": job.topic,
                "lag": total,
                "partitions": {s.partition: s.lag for s in samples},
            }
        )
    )
    return samples


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Consumer lag of a streaming job")
    parser.add_argument("--job", choices=sorted(JOBS), default="price_minute")
    parser.add_argument("--checkpoint", default=None, help="checkpoint dir (default from env)")
    parser.add_argument("--dsn", default=os.environ.get("E1BANK_DSN", ""))
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"))
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    if not args.dsn:
        parser.error("--dsn or E1BANK_DSN is required")
    sample(args.dsn, JOBS[args.job], args.bootstrap, args.checkpoint)
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())


__all__ = [
    "JOBS",
    "LagSample",
    "StreamJob",
    "checkpoint_offsets",
    "compute_lag",
    "kafka_offsets",
    "parse_offsets_file",
    "record",
    "sample",
]
