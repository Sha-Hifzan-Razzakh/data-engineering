from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest

from streaming.coinbase.config import ProducerConfig, parse_config

FIXTURES = Path(__file__).with_name("fixtures")


def fixture_text(name: str) -> str:
    return (FIXTURES / name).read_text().strip()


def frame(seq: int, channel: str = "heartbeats", **extra: Any) -> str:
    body: dict[str, Any] = {
        "channel": channel,
        "timestamp": "2026-12-11T09:30:00Z",
        "sequence_num": seq,
        "events": [],
    }
    body.update(extra)
    return json.dumps(body)


RAW_CONFIG: dict[str, Any] = {
    "websocket": {
        "url": "wss://advanced-trade-ws.coinbase.com",
        "products": ["BTC-USD", "ETH-USD"],
        "channels": ["market_trades", "heartbeats"],
        "stale_after_seconds": 0.5,
    },
    "backoff": {"initial_seconds": 0.5, "max_seconds": 30, "factor": 2.0, "jitter": 0.25},
    "kafka": {
        "bootstrap": "localhost:9092",
        "schema_registry": "http://localhost:8081",
        "producer": {"enable.idempotence": True, "acks": "all"},
        "flush_timeout_seconds": 1,
    },
}


@pytest.fixture
def config() -> ProducerConfig:
    return parse_config(RAW_CONFIG, env={})


class Closed(Exception):
    """Stands in for websockets' ConnectionClosed."""


@dataclass
class FakeSocket:
    """Serves scripted frames; raises Closed when the script runs out (connection dropped)."""

    frames: list[str]
    hang_after: bool = False  # True: block forever after the frames instead of dropping
    sent: list[str] = field(default_factory=list)
    closed: bool = False

    async def send(self, message: str) -> None:
        self.sent.append(message)

    async def recv(self) -> str:
        if self.frames:
            return self.frames.pop(0)
        if self.hang_after:
            await asyncio.Event().wait()
        raise Closed("connection closed")

    async def close(self) -> None:
        self.closed = True


@dataclass
class FakeConnector:
    sockets: list[FakeSocket | Exception]
    urls: list[str] = field(default_factory=list)
    opened: list[FakeSocket] = field(default_factory=list)

    async def __call__(self, url: str) -> FakeSocket:
        self.urls.append(url)
        item = self.sockets.pop(0)
        if isinstance(item, Exception):
            raise item
        self.opened.append(item)
        return item


def recording_sleep() -> tuple[list[float], Callable[[float], Any]]:
    delays: list[float] = []

    async def sleep(seconds: float) -> None:
        delays.append(seconds)

    return delays, sleep
