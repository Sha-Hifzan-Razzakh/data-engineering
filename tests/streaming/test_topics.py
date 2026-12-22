from collections.abc import Mapping
from pathlib import Path

import pytest

from streaming.create_topics import DEFAULT_FILE, TopicSpec, apply, load_specs, plan

SEVEN_DAYS_MS = str(7 * 24 * 3600 * 1000)
THIRTY_DAYS_MS = str(30 * 24 * 3600 * 1000)


class FakeAdmin:
    """In-memory TopicAdmin that records every call."""

    def __init__(self) -> None:
        self.topics: dict[str, int] = {}
        self.config: dict[str, dict[str, str]] = {}
        self.calls: list[tuple[str, str]] = []

    def partitions(self) -> dict[str, int]:
        return dict(self.topics)

    def create(self, spec: TopicSpec) -> None:
        self.calls.append(("create", spec.name))
        self.topics[spec.name] = spec.partitions
        self.config[spec.name] = dict(spec.config)

    def configs(self, name: str, keys: list[str]) -> dict[str, str]:
        return {k: v for k, v in self.config.get(name, {}).items() if k in keys}

    def set_configs(self, name: str, config: Mapping[str, str]) -> None:
        self.calls.append(("set_configs", name))
        self.config.setdefault(name, {}).update(config)

    def add_partitions(self, name: str, total: int) -> None:
        self.calls.append(("add_partitions", name))
        self.topics[name] = total


def test_topics_yaml_parses_and_every_topic_has_retention() -> None:
    specs = load_specs()
    names = {s.name for s in specs}
    assert {
        "e1bank.src.transaction",
        "e1bank.src.account",
        "e1bank.src.loan",
        "e1bank.events.account",
        "market.coinbase.trades",
        "e1bank.dlq",
    } <= names
    for spec in specs:
        assert spec.config.get("retention.ms"), spec.name
        assert spec.config.get("cleanup.policy") == "delete"
        assert spec.partitions >= 1 and spec.replication_factor == 1


def test_retention_is_seven_days_and_thirty_for_dlq() -> None:
    by_name = {s.name: s for s in load_specs()}
    assert by_name["e1bank.dlq"].config["retention.ms"] == THIRTY_DAYS_MS
    for name, spec in by_name.items():
        if name != "e1bank.dlq":
            assert spec.config["retention.ms"] == SEVEN_DAYS_MS, name


def test_duplicate_topic_rejected(tmp_path: Path) -> None:
    path = tmp_path / "t.yaml"
    path.write_text("topics:\n  - name: a\n  - name: a\n")
    with pytest.raises(ValueError, match="duplicate"):
        load_specs(path)


def test_create_topics_is_idempotent() -> None:
    admin = FakeAdmin()
    specs = load_specs(DEFAULT_FILE)
    first = apply(specs, admin)
    assert len(first.create) == len(specs)
    admin.calls.clear()
    second = apply(specs, admin)
    assert second.changes == 0
    assert admin.calls == []


def test_existing_topic_converges_config_and_grows_partitions() -> None:
    admin = FakeAdmin()
    spec = TopicSpec("t", partitions=3, replication_factor=1, config={"retention.ms": "100"})
    admin.topics["t"] = 1
    admin.config["t"] = {"retention.ms": "999"}
    result = apply([spec], admin)
    assert result.reconfigure == {"t": {"retention.ms": "100"}}
    assert result.grow == {"t": 3}
    assert admin.config["t"]["retention.ms"] == "100" and admin.topics["t"] == 3


def test_partition_shrink_is_refused_not_applied() -> None:
    admin = FakeAdmin()
    admin.topics["t"] = 6
    result = plan([TopicSpec("t", partitions=3, replication_factor=1)], admin)
    assert result.shrink_refused == {"t": (6, 3)}
    assert result.changes == 0
