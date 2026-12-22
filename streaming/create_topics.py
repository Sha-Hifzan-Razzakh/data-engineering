"""Create or converge the Kafka topics declared in streaming/topics.yaml.

Idempotent: missing topics are created, existing topics get their declared configs applied
when they differ, and partitions are only ever increased (Kafka cannot shrink them).
confluent-kafka is imported lazily so the planning logic is testable without it.

    python -m streaming.create_topics [--bootstrap localhost:9092] [--file streaming/topics.yaml]
"""

from __future__ import annotations

import argparse
import logging
import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol

import yaml

log = logging.getLogger("streaming.create_topics")
DEFAULT_FILE = Path(__file__).with_name("topics.yaml")


@dataclass(frozen=True)
class TopicSpec:
    name: str
    partitions: int
    replication_factor: int
    config: dict[str, str] = field(default_factory=dict)
    description: str = ""


def load_specs(path: Path = DEFAULT_FILE) -> list[TopicSpec]:
    """Read topics.yaml, merging defaults into each topic."""
    raw: dict[str, Any] = yaml.safe_load(path.read_text())
    defaults: dict[str, Any] = raw.get("defaults", {})
    specs: list[TopicSpec] = []
    seen: set[str] = set()
    for item in raw["topics"]:
        name = str(item["name"])
        if name in seen:
            raise ValueError(f"duplicate topic {name!r} in {path}")
        seen.add(name)
        config = {**defaults.get("config", {}), **item.get("config", {})}
        specs.append(
            TopicSpec(
                name=name,
                partitions=int(item.get("partitions", defaults.get("partitions", 1))),
                replication_factor=int(
                    item.get("replication_factor", defaults.get("replication_factor", 1))
                ),
                config={k: str(v) for k, v in config.items()},
                description=str(item.get("description", "")),
            )
        )
    return specs


class TopicAdmin(Protocol):
    """The operations create_topics needs; a confluent-kafka adapter or a test fake."""

    def partitions(self) -> dict[str, int]:
        """Existing topic name to partition count."""

    def create(self, spec: TopicSpec) -> None: ...

    def configs(self, name: str, keys: list[str]) -> dict[str, str]: ...

    def set_configs(self, name: str, config: Mapping[str, str]) -> None: ...

    def add_partitions(self, name: str, total: int) -> None: ...


@dataclass
class Plan:
    create: list[TopicSpec] = field(default_factory=list)
    reconfigure: dict[str, dict[str, str]] = field(default_factory=dict)
    grow: dict[str, int] = field(default_factory=dict)
    shrink_refused: dict[str, tuple[int, int]] = field(default_factory=dict)

    @property
    def changes(self) -> int:
        return len(self.create) + len(self.reconfigure) + len(self.grow)


def plan(specs: list[TopicSpec], admin: TopicAdmin) -> Plan:
    """Work out what must change to make the cluster match the specs."""
    existing = admin.partitions()
    result = Plan()
    for spec in specs:
        if spec.name not in existing:
            result.create.append(spec)
            continue
        current = admin.configs(spec.name, list(spec.config))
        diff = {k: v for k, v in spec.config.items() if current.get(k) != v}
        if diff:
            result.reconfigure[spec.name] = diff
        have = existing[spec.name]
        if spec.partitions > have:
            result.grow[spec.name] = spec.partitions
        elif spec.partitions < have:
            result.shrink_refused[spec.name] = (have, spec.partitions)
    return result


def apply(specs: list[TopicSpec], admin: TopicAdmin) -> Plan:
    """Apply the plan; returns it so callers can report what changed."""
    todo = plan(specs, admin)
    for spec in todo.create:
        log.info("creating topic %s (%d partitions)", spec.name, spec.partitions)
        admin.create(spec)
    for name, config in todo.reconfigure.items():
        log.info("updating %s config: %s", name, config)
        admin.set_configs(name, config)
    for name, total in todo.grow.items():
        log.info("growing %s to %d partitions", name, total)
        admin.add_partitions(name, total)
    for name, (have, want) in todo.shrink_refused.items():
        log.warning("%s has %d partitions; spec asks %d; Kafka cannot shrink", name, have, want)
    return todo


class ConfluentTopicAdmin:
    """TopicAdmin backed by confluent_kafka.admin.AdminClient."""

    def __init__(self, bootstrap: str, timeout_s: float = 30.0) -> None:
        from confluent_kafka.admin import AdminClient

        self._client = AdminClient({"bootstrap.servers": bootstrap})
        self._timeout = timeout_s

    def partitions(self) -> dict[str, int]:
        meta = self._client.list_topics(timeout=self._timeout)
        return {name: len(t.partitions) for name, t in meta.topics.items()}

    def create(self, spec: TopicSpec) -> None:
        from confluent_kafka.admin import NewTopic

        new = NewTopic(
            spec.name,
            num_partitions=spec.partitions,
            replication_factor=spec.replication_factor,
            config=spec.config,
        )
        for future in self._client.create_topics([new]).values():
            future.result(self._timeout)

    def configs(self, name: str, keys: list[str]) -> dict[str, str]:
        from confluent_kafka.admin import ConfigResource, ResourceType

        resource = ConfigResource(ResourceType.TOPIC, name)
        entries = self._client.describe_configs([resource])[resource].result(self._timeout)
        return {k: entries[k].value for k in keys if k in entries}

    def set_configs(self, name: str, config: Mapping[str, str]) -> None:
        from confluent_kafka.admin import (
            AlterConfigOpType,
            ConfigEntry,
            ConfigResource,
            ResourceType,
        )

        entries = [
            ConfigEntry(k, v, incremental_operation=AlterConfigOpType.SET)
            for k, v in config.items()
        ]
        resource = ConfigResource(ResourceType.TOPIC, name, incremental_configs=entries)
        for future in self._client.incremental_alter_configs([resource]).values():
            future.result(self._timeout)

    def add_partitions(self, name: str, total: int) -> None:
        from confluent_kafka.admin import NewPartitions

        for future in self._client.create_partitions([NewPartitions(name, total)]).values():
            future.result(self._timeout)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0] if __doc__ else None)
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"))
    parser.add_argument("--file", type=Path, default=DEFAULT_FILE)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    result = apply(load_specs(args.file), ConfluentTopicAdmin(args.bootstrap))
    log.info("done: %d change(s)", result.changes)
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
