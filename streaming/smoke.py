"""End-to-end smoke test for the running streaming platform (used by the stream workflow).

Checks, in order: every declared topic exists with its retention; one Avro record round-trips
through Kafka with its schema registered in the schema registry; Kafka Connect lists the
Debezium PostgresConnector plugin; RabbitMQ has the alert queues with their dead-letter
settings; Postgres has the CDC role and publication.

    python -m streaming.smoke
"""

from __future__ import annotations

import logging
import os
import time
import uuid
from collections.abc import Sequence
from typing import Any

import httpx

from streaming.cli_args import parse_no_options
from streaming.create_topics import ConfluentTopicAdmin, load_specs

log = logging.getLogger("streaming.smoke")

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
REGISTRY = os.environ.get("SCHEMA_REGISTRY_URL", "http://localhost:8081")
CONNECT = os.environ.get("CONNECT_URL", "http://localhost:8083")
RABBIT = os.environ.get("RABBITMQ_URL", "http://localhost:15672")
RABBIT_AUTH = (
    os.environ.get("RABBITMQ_USER", "e1bank"),
    os.environ.get("RABBITMQ_PASSWORD", "e1bank"),
)
DSN = os.environ.get("E1BANK_DSN", "postgresql://e1bank:e1bank@localhost:5432/e1bank")

SMOKE_SCHEMA = """
{"type": "record", "name": "SmokeEvent", "namespace": "e1bank.smoke",
 "fields": [{"name": "id", "type": "string"}, {"name": "amount_aed", "type": "double"}]}
"""


def check_topics() -> None:
    admin = ConfluentTopicAdmin(BOOTSTRAP)
    existing = admin.partitions()
    for spec in load_specs():
        assert spec.name in existing, f"topic {spec.name} missing"
        retention = admin.configs(spec.name, ["retention.ms"])["retention.ms"]
        assert retention == spec.config["retention.ms"], f"{spec.name} retention {retention}"
    log.info("topics ok")


def check_avro_round_trip() -> None:
    from confluent_kafka import Consumer, Producer
    from confluent_kafka.schema_registry import SchemaRegistryClient
    from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
    from confluent_kafka.serialization import MessageField, SerializationContext

    topic = "e1bank.dlq"  # exists, one partition; the smoke record is harmless there
    registry = SchemaRegistryClient({"url": REGISTRY})
    serializer = AvroSerializer(registry, SMOKE_SCHEMA)
    deserializer = AvroDeserializer(registry)
    record: dict[str, Any] = {"id": str(uuid.uuid4()), "amount_aed": 36.725}

    producer = Producer({"bootstrap.servers": BOOTSTRAP, "enable.idempotence": True, "acks": "all"})
    ctx = SerializationContext(topic, MessageField.VALUE)
    producer.produce(topic, key=record["id"], value=serializer(record, ctx))
    assert producer.flush(30) == 0, "producer did not deliver"

    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"smoke-{uuid.uuid4()}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([topic])
    deadline = time.monotonic() + 60
    try:
        while time.monotonic() < deadline:
            msg = consumer.poll(1.0)
            if msg is None or msg.error():
                continue
            value = deserializer(msg.value(), ctx)
            if value == record:
                break
        else:
            raise AssertionError("Avro record not consumed back")
    finally:
        consumer.close()
    subjects = httpx.get(f"{REGISTRY}/subjects", timeout=10).raise_for_status().json()
    assert f"{topic}-value" in subjects, f"subject missing: {subjects}"
    log.info("avro round trip ok")


def check_connect() -> None:
    plugins = httpx.get(f"{CONNECT}/connector-plugins", timeout=30).raise_for_status().json()
    classes = {p["class"] for p in plugins}
    assert "io.debezium.connector.postgresql.PostgresConnector" in classes, classes
    log.info("connect ok: Debezium PostgresConnector available")


def check_rabbitmq() -> None:
    queues = httpx.get(f"{RABBIT}/api/queues", auth=RABBIT_AUTH, timeout=10).raise_for_status()
    by_name = {q["name"]: q for q in queues.json()}
    assert {"alerts.notify", "alerts.dead"} <= set(by_name), sorted(by_name)
    args = by_name["alerts.notify"]["arguments"]
    assert args.get("x-dead-letter-exchange") == "alerts.dlx", args
    assert args.get("x-delivery-limit") == 3, args
    log.info("rabbitmq ok")


def check_postgres() -> None:
    import psycopg

    with psycopg.connect(DSN) as conn:
        role = conn.execute(
            "SELECT rolreplication FROM pg_roles WHERE rolname = 'debezium'"
        ).fetchone()
        pub = conn.execute("SELECT 1 FROM pg_publication WHERE pubname = 'e1bank_pub'").fetchone()
        wal = conn.execute("SHOW wal_level").fetchone()
    assert role == (True,), "debezium role missing or lacks REPLICATION"
    assert pub == (1,), "publication e1bank_pub missing"
    assert wal == ("logical",), f"wal_level {wal}"
    log.info("postgres ok")


def main(argv: Sequence[str] | None = None) -> int:
    parse_no_options("streaming.smoke", __doc__, argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    for check in (
        check_postgres,
        check_topics,
        check_avro_round_trip,
        check_connect,
        check_rabbitmq,
    ):
        check()
    log.info("streaming platform smoke test passed")
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
