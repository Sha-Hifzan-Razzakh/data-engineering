"""End-to-end CDC smoke test (stream workflow): replay → Postgres → Debezium → Kafka.

Runs migrations, stages the tiny Berka fixture, registers the event schemas (and proves a
breaking change is refused), registers both connectors, replays the first day, then checks:

* the day's transactions arrive on ``e1bank.src.transaction`` as Avro change events (op ``c``);
* ``AccountOpened`` and one ``TransactionPosted`` per transaction arrive on
  ``e1bank.events.account``, keyed by account id, with ``eventType`` headers, and each payload
  validates against its registered Avro contract;
* replaying to the end emits ``LoanStatusChanged`` for the loan that finishes at maturity.

    python -m streaming.cdc_smoke
"""

from __future__ import annotations

import json
import logging
import os
import time
import uuid
from collections.abc import Callable, Sequence
from datetime import date
from pathlib import Path
from typing import Any

import httpx
import psycopg

from de_core.state import migrate
from e1.replay import engine
from streaming import register_connectors, register_schemas
from streaming.cli_args import parse_no_options

log = logging.getLogger("streaming.cdc_smoke")

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
REGISTRY = os.environ.get("SCHEMA_REGISTRY_URL", "http://localhost:8081")
CONNECT = os.environ.get("CONNECT_URL", "http://localhost:8083")
DSN = os.environ.get("E1BANK_DSN", "postgresql://e1bank:e1bank@localhost:5432/e1bank")
FIXTURES = Path(__file__).resolve().parents[1] / "tests" / "e1" / "replay" / "fixtures"
CDC_TOPIC = "e1bank.src.transaction"
EVENTS_TOPIC = register_schemas.EVENTS_TOPIC
FIRST_DAY = date(2021, 1, 1)
FINISHED_LOAN = 5314  # recorded status A in the fixture: flips from C at maturity


def _consume_until(
    topic: str,
    decode: Callable[[Any], dict[str, Any] | None],
    done: Callable[[list[dict[str, Any]]], bool],
    timeout_s: float = 180.0,
) -> list[dict[str, Any]]:
    from confluent_kafka import Consumer

    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"cdc-smoke-{uuid.uuid4()}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([topic])
    seen: list[dict[str, Any]] = []
    deadline = time.monotonic() + timeout_s
    try:
        while time.monotonic() < deadline:
            msg = consumer.poll(1.0)
            if msg is None or msg.error():
                continue
            record = decode(msg)
            if record is not None:
                seen.append(record)
                if done(seen):
                    return seen
    finally:
        consumer.close()
    raise AssertionError(f"{topic}: condition not met after {timeout_s:.0f}s; saw {seen[-5:]}")


def check_table_cdc(expected_ids: set[int]) -> None:
    from confluent_kafka.schema_registry import SchemaRegistryClient
    from confluent_kafka.schema_registry.avro import AvroDeserializer
    from confluent_kafka.serialization import MessageField, SerializationContext

    deserializer = AvroDeserializer(SchemaRegistryClient({"url": REGISTRY}))

    def decode(msg: Any) -> dict[str, Any] | None:
        if msg.value() is None:  # tombstone
            return None
        value = deserializer(msg.value(), SerializationContext(msg.topic(), MessageField.VALUE))
        return value if isinstance(value, dict) else None

    def done(seen: list[dict[str, Any]]) -> bool:
        created = {r["after"]["trans_id"] for r in seen if r.get("op") == "c" and r.get("after")}
        return expected_ids <= created

    _consume_until(CDC_TOPIC, decode, done)
    log.info("table CDC ok: %s on %s", sorted(expected_ids), CDC_TOPIC)


def _decode_event(msg: Any) -> dict[str, Any] | None:
    headers = {k: (v.decode() if isinstance(v, bytes) else v) for k, v in (msg.headers() or [])}
    payload = json.loads(msg.value()) if msg.value() else None
    if payload is None:
        return None
    key = msg.key().decode() if isinstance(msg.key(), bytes) else msg.key()
    return {
        "key": key,
        "type": headers.get("eventType"),
        "id": headers.get("id"),
        "payload": payload,
    }


def check_events(expected_ids: set[int], account_id: int) -> None:
    from fastavro import parse_schema
    from fastavro.validation import validate

    def done(seen: list[dict[str, Any]]) -> bool:
        posted = {e["payload"]["trans_id"] for e in seen if e["type"] == "TransactionPosted"}
        opened = any(
            e["type"] == "AccountOpened" and e["payload"]["account_id"] == account_id for e in seen
        )
        return opened and expected_ids <= posted

    seen = _consume_until(EVENTS_TOPIC, _decode_event, done)
    with httpx.Client(base_url=REGISTRY, timeout=30) as client:
        contracts = {
            name: parse_schema(register_schemas.latest_schema(client, name))
            for name in ("AccountOpened", "TransactionPosted", "LoanStatusChanged")
        }
    for event in seen:
        assert event["type"] in contracts, f"unknown eventType header: {event}"
        assert event["key"] == str(event["payload"]["account_id"]), f"key != account_id: {event}"
        assert event["id"], f"missing id header: {event}"
        validate(event["payload"], contracts[event["type"]], raise_errors=True)
    log.info("outbox events ok: %s events validated against registered contracts", len(seen))


def check_loan_status_changed() -> None:
    def done(seen: list[dict[str, Any]]) -> bool:
        return any(
            e["type"] == "LoanStatusChanged"
            and e["payload"]["loan_id"] == FINISHED_LOAN
            and e["payload"]["old_status"] == "C"
            and e["payload"]["new_status"] == "A"
            for e in seen
        )

    _consume_until(EVENTS_TOPIC, _decode_event, done)
    log.info("LoanStatusChanged ok for loan %s", FINISHED_LOAN)


def main(argv: Sequence[str] | None = None) -> int:
    parse_no_options("streaming.cdc_smoke", __doc__, argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    migrate.upgrade(DSN)
    engine.init(DSN, FIXTURES, reset=True)
    register_schemas.register_all(REGISTRY, verify=True)
    register_connectors.register_all(CONNECT)

    assert engine.advance(DSN, 1) == [FIRST_DAY]
    with psycopg.connect(DSN) as conn:
        rows = conn.execute(
            "SELECT trans_id, account_id FROM src.transaction WHERE trans_date = %s", (FIRST_DAY,)
        ).fetchall()
    assert rows, "fixture has no transaction on the first day"
    expected = {int(r[0]) for r in rows}
    check_table_cdc(expected)
    check_events(expected, int(rows[0][1]))

    engine.advance(DSN, 2000)
    check_loan_status_changed()
    log.info("CDC smoke test passed")
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
