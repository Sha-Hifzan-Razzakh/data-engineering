"""Re-publish dead letters from ``e1bank.dlq`` to their source topic after a fix.

Every dead-letter record keeps the original key and value bytes (base64), the source
topic, partition and offset (P4 columns tab), so a message rejected by ``cdc_to_silver``
can be sent again once the cause is fixed (a new schema registered, a bug in the job
fixed). Because the silver MERGE only applies an event whose LSN is newer than the stored
row, replaying an old change can never roll a row back.

Dry run by default: it lists what would be sent. ``--execute`` produces with an idempotent
producer and adds headers ``dlq_id`` and ``dlq_replayed_at`` to each message.

    python -m streaming.spark.dlq_replay --rule K01 --source-topic e1bank.src.transaction
    python -m streaming.spark.dlq_replay --dlq-id 2f1c... --execute
"""

from __future__ import annotations

import argparse
import base64
import json
import logging
import os
import uuid
from collections.abc import Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Protocol

from streaming.spark.config import DLQ_TOPIC

log = logging.getLogger("streaming.spark.dlq_replay")


@dataclass(frozen=True)
class DeadLetter:
    """One parsed ``e1bank.dlq`` record."""

    dlq_id: str
    job_name: str
    failed_rule: str
    error_class: str
    error_message: str
    source_topic: str
    source_partition: int
    source_offset: int
    source_key: bytes | None
    source_value: bytes | None
    schema_id: int | None
    failed_at: str


def _b64(value: Any) -> bytes | None:
    return base64.b64decode(value) if value else None


def parse(value: bytes | str) -> DeadLetter:
    """Parse the JSON value of a dead-letter message."""
    doc = json.loads(value)
    return DeadLetter(
        dlq_id=str(doc["dlq_id"]),
        job_name=str(doc.get("job_name", "")),
        failed_rule=str(doc["failed_rule"]),
        error_class=str(doc.get("error_class", "")),
        error_message=str(doc.get("error_message", "")),
        source_topic=str(doc["source_topic"]),
        source_partition=int(doc["source_partition"]),
        source_offset=int(doc["source_offset"]),
        source_key=_b64(doc.get("source_key")),
        source_value=_b64(doc.get("source_value")),
        schema_id=int(doc["schema_id"]) if doc.get("schema_id") is not None else None,
        failed_at=str(doc.get("failed_at", "")),
    )


@dataclass(frozen=True)
class Selection:
    """Which dead letters to replay. Empty fields match everything."""

    dlq_ids: frozenset[str] = frozenset()
    rules: frozenset[str] = frozenset()
    source_topic: str | None = None
    job_name: str | None = None
    min_source_offset: int | None = None
    max_source_offset: int | None = None

    def matches(self, letter: DeadLetter) -> bool:
        if self.dlq_ids and letter.dlq_id not in self.dlq_ids:
            return False
        if self.rules and letter.failed_rule not in self.rules:
            return False
        if self.source_topic and letter.source_topic != self.source_topic:
            return False
        if self.job_name and letter.job_name != self.job_name:
            return False
        if self.min_source_offset is not None and letter.source_offset < self.min_source_offset:
            return False
        return self.max_source_offset is None or letter.source_offset <= self.max_source_offset


def select(letters: Iterable[DeadLetter], selection: Selection) -> list[DeadLetter]:
    """Matching dead letters, one per ``dlq_id`` (a retried batch may write the same id twice)."""
    seen: set[str] = set()
    out: list[DeadLetter] = []
    for letter in letters:
        if letter.dlq_id in seen or not selection.matches(letter):
            continue
        seen.add(letter.dlq_id)
        out.append(letter)
    return out


@dataclass(frozen=True)
class Outgoing:
    topic: str
    key: bytes | None
    value: bytes | None
    headers: tuple[tuple[str, bytes], ...]


def to_outgoing(
    letter: DeadLetter, target_topic: str | None = None, now: datetime | None = None
) -> Outgoing:
    """The message to send back: original key and value, plus replay headers."""
    stamp = (now or datetime.now(UTC)).isoformat()
    return Outgoing(
        topic=target_topic or letter.source_topic,
        key=letter.source_key,
        value=letter.source_value,
        headers=(("dlq_id", letter.dlq_id.encode()), ("dlq_replayed_at", stamp.encode())),
    )


class Producer(Protocol):
    def produce(self, topic: str, value: Any = ..., key: Any = ..., headers: Any = ...) -> None: ...

    def flush(self, timeout: float = ...) -> int: ...


def replay(
    letters: Sequence[DeadLetter],
    producer: Producer | None,
    *,
    target_topic: str | None = None,
    execute: bool = False,
) -> list[Outgoing]:
    """Send (or, in a dry run, only list) the outgoing messages."""
    outgoing = [to_outgoing(letter, target_topic) for letter in letters]
    for msg, letter in zip(outgoing, letters, strict=True):
        log.info(
            json.dumps(
                {
                    "action": "replay" if execute else "dry_run",
                    "dlq_id": letter.dlq_id,
                    "rule": letter.failed_rule,
                    "to": msg.topic,
                    "source_offset": letter.source_offset,
                }
            )
        )
        if execute:
            if producer is None:
                raise ValueError("execute=True needs a producer")
            producer.produce(msg.topic, value=msg.value, key=msg.key, headers=list(msg.headers))
    if execute and producer is not None:
        remaining = producer.flush(30)
        if remaining:
            raise RuntimeError(f"{remaining} replayed messages were not delivered")
    return outgoing


def read_dlq(
    bootstrap: str, topic: str = DLQ_TOPIC, timeout_s: float = 30.0
) -> Iterator[DeadLetter]:
    """Read the dead-letter topic from the start up to its current end offsets."""
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"dlq-replay-{uuid.uuid4()}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    try:
        meta = consumer.list_topics(topic, timeout=timeout_s)
        partitions = list(meta.topics[topic].partitions)
        ends: dict[int, int] = {}
        for p in partitions:
            _, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=timeout_s)
            ends[p] = high
        pending = {p for p, high in ends.items() if high > 0}
        consumer.assign([TopicPartition(topic, p, 0) for p in partitions])
        while pending:
            msg = consumer.poll(timeout_s)
            if msg is None:
                break
            if msg.error():
                continue
            part, offset, value = msg.partition(), msg.offset(), msg.value()
            if value is not None:
                try:
                    yield parse(value)
                except (ValueError, KeyError) as exc:
                    log.warning("skipping unreadable dead letter at %s/%s: %s", part, offset, exc)
            if part is not None and offset is not None and offset + 1 >= ends.get(part, 0):
                pending.discard(part)
    finally:
        consumer.close()


def main(
    argv: list[str] | None = None, producer_factory: Callable[[str], Producer] | None = None
) -> int:
    parser = argparse.ArgumentParser(description="Replay dead letters from e1bank.dlq")
    parser.add_argument("--dlq-id", action="append", default=[])
    parser.add_argument("--rule", action="append", default=[], help="K01, K02, K04 …")
    parser.add_argument("--source-topic")
    parser.add_argument("--job-name")
    parser.add_argument("--min-offset", type=int)
    parser.add_argument("--max-offset", type=int)
    parser.add_argument("--target-topic", help="send somewhere other than the source topic")
    parser.add_argument("--execute", action="store_true", help="really produce (default: dry run)")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
    selection = Selection(
        dlq_ids=frozenset(args.dlq_id),
        rules=frozenset(args.rule),
        source_topic=args.source_topic,
        job_name=args.job_name,
        min_source_offset=args.min_offset,
        max_source_offset=args.max_offset,
    )
    chosen = select(read_dlq(bootstrap), selection)
    producer: Producer | None = None
    if args.execute:
        if producer_factory is not None:
            producer = producer_factory(bootstrap)
        else:
            from confluent_kafka import Producer as KafkaProducer

            kafka: Any = KafkaProducer(
                {"bootstrap.servers": bootstrap, "enable.idempotence": True, "acks": "all"}
            )
            producer = kafka
    replay(chosen, producer, target_topic=args.target_topic, execute=args.execute)
    log.info(
        "%s dead letters %s", len(chosen), "replayed" if args.execute else "selected (dry run)"
    )
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
