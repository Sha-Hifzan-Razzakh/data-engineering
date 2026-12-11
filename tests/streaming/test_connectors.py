import json
from pathlib import Path

import pytest

from streaming import register_connectors as rc

CONNECTORS = Path(rc.__file__).parent / "connectors"


def _raw(name: str) -> dict[str, str]:
    config: dict[str, str] = json.loads((CONNECTORS / f"{name}.json").read_text())["config"]
    return config


def test_both_connectors_load_with_required_keys() -> None:
    specs = {s.name: s for s in rc.load_specs(env={})}
    assert set(specs) == {"e1bank-src-cdc", "e1bank-outbox"}
    for spec in specs.values():
        for key in rc.REQUIRED_KEYS:
            assert spec.config[key], f"{spec.name}: {key} empty"
        assert spec.config["plugin.name"] == "pgoutput"
        assert spec.config["publication.name"] == "e1bank_pub"
        assert spec.config["publication.autocreate.mode"] == "disabled"
        assert "heartbeat.action.query" in spec.config
        assert "src.debezium_heartbeat" in spec.config["heartbeat.action.query"]
        assert spec.config["slot.name"] in spec.config["heartbeat.action.query"]


def test_table_cdc_settings_match_the_spec() -> None:
    config = _raw("e1bank-src-cdc")
    assert config["topic.prefix"] == "e1bank"  # topics e1bank.src.<table>
    assert config["table.include.list"] == "src.transaction,src.account,src.loan"
    assert config["decimal.handling.mode"] == "precise"
    assert config["time.precision.mode"] == "adaptive"
    assert config["tombstones.on.delete"] == "true"  # ADR-031: deletes become tombstones
    assert config["value.converter"] == "io.confluent.connect.avro.AvroConverter"


def test_outbox_router_settings_match_the_spec() -> None:
    config = _raw("e1bank-outbox")
    assert config["table.include.list"] == "src.outbox"
    assert config["transforms.outbox.type"] == "io.debezium.transforms.outbox.EventRouter"
    assert config["transforms.outbox.table.field.event.id"] == "event_id"
    assert config["transforms.outbox.table.field.event.key"] == "aggregate_id"
    assert config["transforms.outbox.table.field.event.payload"] == "payload"
    # timestamptz reaches the router as a ZonedTimestamp string, but the router's timestamp
    # field must be INT64; without it the message timestamp is the change's commit time.
    assert "transforms.outbox.table.field.event.timestamp" not in config
    assert config["transforms.outbox.route.by.field"] == "aggregate_type"
    assert config["transforms.outbox.table.expand.json.payload"] == "true"
    assert (
        "event_type:header:eventType"
        in config["transforms.outbox.table.fields.additional.placement"]
    )
    assert config["tombstones.on.delete"] == "false"  # the router ignores outbox pruning


def test_router_placeholder_survives_substitution() -> None:
    spec = next(s for s in rc.load_specs(env={}) if s.name == "e1bank-outbox")
    assert (
        spec.config["transforms.outbox.route.topic.replacement"] == "e1bank.events.${routedByValue}"
    )


def test_substitution_uses_env_then_default_and_fails_without_either() -> None:
    assert rc.substitute("${DEBEZIUM_PASSWORD:-debezium}", {}) == "debezium"
    assert rc.substitute("${DEBEZIUM_PASSWORD:-debezium}", {"DEBEZIUM_PASSWORD": "s3"}) == "s3"
    with pytest.raises(rc.ConnectorError, match="NOT_SET"):
        rc.substitute("${NOT_SET}", {})


def test_password_comes_from_env_not_the_file() -> None:
    assert "${DEBEZIUM_PASSWORD" in _raw("e1bank-src-cdc")["database.password"]
    spec = next(
        s for s in rc.load_specs(env={"DEBEZIUM_PASSWORD": "x"}) if s.name == "e1bank-src-cdc"
    )
    assert spec.config["database.password"] == "x"


def test_duplicate_slot_names_are_rejected(tmp_path: Path) -> None:
    for name in ("a", "b"):
        config = _raw("e1bank-src-cdc") | {"topic.prefix": name}
        (tmp_path / f"{name}.json").write_text(json.dumps({"name": name, "config": config}))
    with pytest.raises(rc.ConnectorError, match="slot names must be unique"):
        rc.load_specs(tmp_path, env={})


@pytest.mark.parametrize(
    ("status", "state"),
    [
        ({"connector": {"state": "RUNNING"}, "tasks": [{"state": "RUNNING"}]}, "RUNNING"),
        ({"connector": {"state": "RUNNING"}, "tasks": []}, "PENDING"),
        ({"connector": {"state": "RUNNING"}, "tasks": [{"state": "FAILED"}]}, "FAILED"),
        ({"connector": {"state": "UNASSIGNED"}, "tasks": [{"state": "RUNNING"}]}, "PENDING"),
    ],
)
def test_connector_state(status: dict[str, object], state: str) -> None:
    assert rc.connector_state(status) == state
