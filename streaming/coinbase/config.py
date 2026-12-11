"""Typed producer configuration loaded from config.yaml with ${VAR:-default} substitution."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

DEFAULT_CONFIG = Path(__file__).with_name("config.yaml")
_ENV = re.compile(r"\$\{(?P<name>[A-Z0-9_]+)(?::-(?P<default>[^}]*))?\}")
VALID_CHANNELS = frozenset({"market_trades", "heartbeats"})


class ConfigError(ValueError):
    """The producer configuration is invalid."""


@dataclass(frozen=True)
class WebsocketConfig:
    url: str
    products: tuple[str, ...]
    channels: tuple[str, ...]
    stale_after_seconds: float = 15.0
    max_message_bytes: int = 4 * 1024 * 1024


@dataclass(frozen=True)
class BackoffConfig:
    initial_seconds: float = 0.5
    max_seconds: float = 30.0
    factor: float = 2.0
    jitter: float = 0.25


@dataclass(frozen=True)
class KafkaConfig:
    bootstrap: str
    schema_registry: str
    topic: str = "market.coinbase.trades"
    dlq_topic: str = "e1bank.dlq"
    producer: dict[str, Any] = field(default_factory=dict)
    flush_timeout_seconds: float = 10.0


@dataclass(frozen=True)
class ProducerConfig:
    websocket: WebsocketConfig
    backoff: BackoffConfig
    kafka: KafkaConfig


def _substitute(value: Any, env: dict[str, str]) -> Any:
    if isinstance(value, str):

        def repl(m: re.Match[str]) -> str:
            name, default = m.group("name"), m.group("default")
            if name in env:
                return env[name]
            if default is not None:
                return default
            raise ConfigError(f"environment variable {name} is not set")

        return _ENV.sub(repl, value)
    if isinstance(value, dict):
        return {k: _substitute(v, env) for k, v in value.items()}
    if isinstance(value, list):
        return [_substitute(v, env) for v in value]
    return value


def parse_config(raw: dict[str, Any], env: dict[str, str] | None = None) -> ProducerConfig:
    """Build a ProducerConfig from parsed YAML, validating the fields that matter."""
    data = _substitute(raw, dict(os.environ) if env is None else env)
    try:
        ws = data["websocket"]
        kafka = data["kafka"]
    except KeyError as exc:
        raise ConfigError(f"missing section {exc.args[0]}") from exc
    products = tuple(ws.get("products") or ())
    channels = tuple(ws.get("channels") or ())
    if not products:
        raise ConfigError("websocket.products must list at least one product")
    unknown = set(channels) - VALID_CHANNELS
    if unknown or "market_trades" not in channels:
        raise ConfigError(
            f"websocket.channels must include market_trades; unknown: {sorted(unknown)}"
        )
    if "heartbeats" not in channels:
        raise ConfigError("websocket.channels must include heartbeats so channels stay open")
    if not str(ws.get("url", "")).startswith("wss://"):
        raise ConfigError("websocket.url must be a wss:// URL")
    producer = dict(kafka.get("producer") or {})
    if producer.get("enable.idempotence") is not True or str(producer.get("acks")) != "all":
        raise ConfigError("kafka.producer must set enable.idempotence: true and acks: all")
    b = data.get("backoff") or {}
    return ProducerConfig(
        websocket=WebsocketConfig(
            url=str(ws["url"]),
            products=products,
            channels=channels,
            stale_after_seconds=float(ws.get("stale_after_seconds", 15)),
            max_message_bytes=int(ws.get("max_message_bytes", 4 * 1024 * 1024)),
        ),
        backoff=BackoffConfig(
            initial_seconds=float(b.get("initial_seconds", 0.5)),
            max_seconds=float(b.get("max_seconds", 30)),
            factor=float(b.get("factor", 2.0)),
            jitter=float(b.get("jitter", 0.25)),
        ),
        kafka=KafkaConfig(
            bootstrap=str(kafka["bootstrap"]),
            schema_registry=str(kafka["schema_registry"]),
            topic=str(kafka.get("topic", "market.coinbase.trades")),
            dlq_topic=str(kafka.get("dlq_topic", "e1bank.dlq")),
            producer=producer,
            flush_timeout_seconds=float(kafka.get("flush_timeout_seconds", 10)),
        ),
    )


def load_config(path: Path = DEFAULT_CONFIG, env: dict[str, str] | None = None) -> ProducerConfig:
    raw = yaml.safe_load(path.read_text())
    if not isinstance(raw, dict):
        raise ConfigError(f"{path} is not a mapping")
    return parse_config(raw, env)
