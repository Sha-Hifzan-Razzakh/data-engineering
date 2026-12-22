"""Static checks on the compose file, Connect image and RabbitMQ definitions (no Docker)."""

from pathlib import Path

import yaml

from streaming.rabbit_setup import load_definitions

ROOT = Path(__file__).resolve().parents[2]


def compose() -> dict:  # type: ignore[type-arg]
    return yaml.safe_load((ROOT / "docker-compose.stream.yml").read_text())


def test_stream_services_have_healthchecks() -> None:
    services = compose()["services"]
    for name in ("kafka", "schema-registry", "connect", "rabbitmq"):
        assert "healthcheck" in services[name], name
    assert services["kafka-ui"]["profiles"] == ["ui"]


def test_kafka_runs_kraft_without_auto_topic_creation() -> None:
    env = compose()["services"]["kafka"]["environment"]
    assert env["KAFKA_PROCESS_ROLES"] == "broker,controller"
    assert env["KAFKA_AUTO_CREATE_TOPICS_ENABLE"] == "false"
    assert "ZOOKEEPER" not in " ".join(env)


def test_connect_uses_avro_and_registry() -> None:
    env = compose()["services"]["connect"]["environment"]
    assert env["CONNECT_VALUE_CONVERTER"] == "io.confluent.connect.avro.AvroConverter"
    assert env["CONNECT_VALUE_CONVERTER_SCHEMA_REGISTRY_URL"] == "http://schema-registry:8081"
    dockerfile = (ROOT / "streaming/connect/Dockerfile").read_text()
    assert "debezium-connector-postgres" in dockerfile


def test_registry_defaults_to_backward_compatibility() -> None:
    env = compose()["services"]["schema-registry"]["environment"]
    assert env["SCHEMA_REGISTRY_SCHEMA_COMPATIBILITY_LEVEL"] == "backward"


def test_postgres_init_script_mounted() -> None:
    volumes = compose()["services"]["postgres"]["volumes"]
    assert any("init_replication.sh" in v for v in volumes)


def test_rabbitmq_definitions_dead_letter_after_three_deliveries() -> None:
    defs = load_definitions()
    queues = {q["name"]: q for q in defs["queues"]}
    notify = queues["alerts.notify"]["arguments"]
    assert notify["x-dead-letter-exchange"] == "alerts.dlx"
    assert notify["x-delivery-limit"] == 3
    assert notify["x-queue-type"] == "quorum"
    bindings = {(b["source"], b["destination"]) for b in defs["bindings"]}
    assert ("alerts.dlx", "alerts.dead") in bindings
    assert "users" not in defs
