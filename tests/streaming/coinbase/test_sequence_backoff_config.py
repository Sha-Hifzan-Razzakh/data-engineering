from __future__ import annotations

from typing import Any

import pytest

from streaming.coinbase.backoff import Backoff
from streaming.coinbase.config import DEFAULT_CONFIG, ConfigError, load_config, parse_config
from streaming.coinbase.sequence import SequenceTracker
from tests.streaming.coinbase.conftest import RAW_CONFIG


def test_gap_detection_flags_a_skipped_sequence() -> None:
    tracker = SequenceTracker("c-1")
    assert tracker.observe(0) is None
    assert tracker.observe(1) is None
    gap = tracker.observe(4)
    assert gap is not None
    assert (gap.expected, gap.received, gap.missing) == (2, 4, 2)
    assert tracker.gaps == 1 and tracker.missing_messages == 2
    assert tracker.observe(5) is None


def test_repeats_count_as_out_of_order_not_gaps() -> None:
    tracker = SequenceTracker("c-1")
    for seq in (10, 11, 11, 9, 12):
        assert tracker.observe(seq) is None
    assert tracker.out_of_order == 2 and tracker.gaps == 0


def test_first_message_sets_the_baseline_wherever_it_starts() -> None:
    tracker = SequenceTracker("c-2")
    assert tracker.observe(57) is None
    assert tracker.observe(58) is None


def test_backoff_grows_caps_and_resets() -> None:
    backoff = Backoff(initial=0.5, maximum=4, factor=2, jitter=0, rand=lambda: 0.5)
    assert [backoff.next_delay() for _ in range(5)] == [0.5, 1.0, 2.0, 4.0, 4.0]
    backoff.reset()
    assert backoff.next_delay() == 0.5


def test_backoff_jitter_stays_within_band() -> None:
    low = Backoff(initial=1, maximum=10, factor=2, jitter=0.25, rand=lambda: 0.0)
    high = Backoff(initial=1, maximum=10, factor=2, jitter=0.25, rand=lambda: 1.0)
    assert low.next_delay() == pytest.approx(0.75)
    assert high.next_delay() == pytest.approx(1.25)


def test_first_reconnect_is_inside_the_five_second_target() -> None:
    config = load_config(DEFAULT_CONFIG, env={})
    b = config.backoff
    assert b.initial_seconds * (1 + b.jitter) < 5


def test_shipped_config_loads_with_env_defaults() -> None:
    config = load_config(DEFAULT_CONFIG, env={"KAFKA_BOOTSTRAP": "kafka:29092"})
    assert config.kafka.bootstrap == "kafka:29092"
    assert config.kafka.schema_registry == "http://localhost:8081"
    assert config.websocket.url == "wss://advanced-trade-ws.coinbase.com"
    assert set(config.websocket.channels) == {"market_trades", "heartbeats"}


def _with(path: tuple[str, str], value: Any) -> dict[str, Any]:
    raw = {k: dict(v) for k, v in RAW_CONFIG.items()}
    raw[path[0]][path[1]] = value
    return raw


@pytest.mark.parametrize(
    ("path", "value", "fragment"),
    [
        (("websocket", "channels"), ["market_trades"], "heartbeats"),
        (("websocket", "channels"), ["heartbeats", "level2"], "market_trades"),
        (("websocket", "products"), [], "products"),
        (("websocket", "url"), "ws://insecure", "wss://"),
        (("kafka", "producer"), {"acks": "1"}, "idempotence"),
    ],
)
def test_invalid_config_is_rejected(path: tuple[str, str], value: Any, fragment: str) -> None:
    with pytest.raises(ConfigError, match=fragment):
        parse_config(_with(path, value), env={})


def test_missing_env_without_default_fails() -> None:
    raw = _with(("kafka", "bootstrap"), "${NO_SUCH_VAR}")
    with pytest.raises(ConfigError, match="NO_SUCH_VAR"):
        parse_config(raw, env={})
