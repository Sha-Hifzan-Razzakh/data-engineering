"""Where parsed trades, rejections and gaps go.

`TradeSink` is the seam the producer loop talks to. `KafkaSink` writes Avro trades to
market.coinbase.trades (key product_id) with an idempotent producer, and JSON dead-letter
records to e1bank.dlq; `MemorySink` collects everything for tests.
"""

from __future__ import annotations

import base64
import json
import logging
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol

from streaming.coinbase.config import KafkaConfig
from streaming.coinbase.messages import Rejection, TradeRecord
from streaming.coinbase.sequence import Gap

log = logging.getLogger("streaming.coinbase.sink")
SCHEMA_FILE = Path(__file__).resolve().parents[1] / "schemas" / "coinbase_trade.avsc"
JOB_NAME = "coinbase_producer"
SOURCE_TOPIC = "coinbase.ws.market_trades"  # the websocket feed, before Kafka


def dlq_record(rejection: Rejection, *, failed_at: datetime | None = None) -> dict[str, Any]:
    """A dead-letter record in the e1bank.dlq JSON shape (P4 columns tab).

    The producer rejects frames before they reach Kafka, so partition and offset are -1 and the
    raw websocket payload goes in source_value.
    """
    return {
        "dlq_id": str(uuid.uuid4()),
        "job_name": JOB_NAME,
        "failed_rule": rejection.rule,
        "error_class": rejection.error_class,
        "error_message": rejection.error_message[:2000],
        "source_topic": SOURCE_TOPIC,
        "source_partition": -1,
        "source_offset": -1,
        "source_key": (
            base64.b64encode(rejection.product_id.encode()).decode()
            if rejection.product_id
            else None
        ),
        "source_value": base64.b64encode(rejection.raw.encode("utf-8")).decode(),
        "schema_id": None,
        "failed_at": (failed_at or datetime.now(UTC)).isoformat(),
    }


class TradeSink(Protocol):
    def trade(self, record: TradeRecord) -> None: ...

    def reject(self, rejection: Rejection) -> None: ...

    def gap(self, gap: Gap) -> None: ...

    def poll(self) -> None: ...

    def flush(self, timeout: float) -> int:
        """Deliver everything pending; return the number of messages still undelivered."""
        ...


@dataclass
class MemorySink:
    trades: list[TradeRecord] = field(default_factory=list)
    dead_letters: list[dict[str, Any]] = field(default_factory=list)
    gaps: list[Gap] = field(default_factory=list)
    flushed: int = 0

    def trade(self, record: TradeRecord) -> None:
        self.trades.append(record)

    def reject(self, rejection: Rejection) -> None:
        self.dead_letters.append(dlq_record(rejection))

    def gap(self, gap: Gap) -> None:
        self.gaps.append(gap)

    def poll(self) -> None:
        return None

    def flush(self, timeout: float) -> int:
        self.flushed += 1
        return 0


class KafkaSink:
    """Idempotent Avro producer for trades plus JSON dead letters (confluent-kafka)."""

    def __init__(self, config: KafkaConfig, schema_file: Path = SCHEMA_FILE) -> None:
        from confluent_kafka import Producer
        from confluent_kafka.schema_registry import SchemaRegistryClient
        from confluent_kafka.schema_registry.avro import AvroSerializer
        from confluent_kafka.serialization import (
            MessageField,
            SerializationContext,
            StringSerializer,
        )

        self._config = config
        conf: dict[str, Any] = {"bootstrap.servers": config.bootstrap, **config.producer}
        conf["enable.idempotence"] = True
        conf["acks"] = "all"
        self._producer = Producer(conf)
        registry = SchemaRegistryClient({"url": config.schema_registry})
        self._value = AvroSerializer(
            registry, schema_file.read_text(), to_dict=lambda record, _ctx: record
        )
        self._key = StringSerializer("utf_8")
        self._ctx = SerializationContext(config.topic, MessageField.VALUE)
        self.failed_deliveries = 0
        self.delivered = 0

    def _on_delivery(self, err: Any, _msg: Any) -> None:
        if err is not None:
            self.failed_deliveries += 1
            log.error("delivery failed", extra={"error": str(err)})
        else:
            self.delivered += 1

    def _produce(self, topic: str, key: bytes | None, value: bytes) -> None:
        while True:
            try:
                self._producer.produce(topic, key=key, value=value, on_delivery=self._on_delivery)
                return
            except BufferError:
                # Local queue full: serve delivery reports, then retry (back-pressure).
                self._producer.poll(0.5)

    def trade(self, record: TradeRecord) -> None:
        value = self._value(record.to_avro(), self._ctx)
        if value is None:  # pragma: no cover - serializer never returns None for a record
            raise ValueError("Avro serializer returned no bytes")
        self._produce(self._config.topic, self._key(record.product_id), value)

    def reject(self, rejection: Rejection) -> None:
        payload = json.dumps(dlq_record(rejection)).encode()
        key = rejection.product_id.encode() if rejection.product_id else None
        self._produce(self._config.dlq_topic, key, payload)

    def gap(self, gap: Gap) -> None:
        log.warning(
            "sequence gap",
            extra={
                "connection_id": gap.connection_id,
                "expected": gap.expected,
                "received": gap.received,
                "missing": gap.missing,
            },
        )

    def poll(self) -> None:
        self._producer.poll(0)

    def flush(self, timeout: float) -> int:
        remaining = int(self._producer.flush(timeout))
        if remaining:
            log.error("messages left undelivered at flush", extra={"remaining": remaining})
        return remaining
