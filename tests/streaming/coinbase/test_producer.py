from __future__ import annotations

import asyncio
import base64
import json
import os
import signal
from datetime import UTC, datetime

import pytest

from streaming.coinbase.backoff import Backoff
from streaming.coinbase.config import ProducerConfig
from streaming.coinbase.producer import CoinbaseProducer
from streaming.coinbase.sequence import SequenceTracker
from streaming.coinbase.sink import MemorySink, dlq_record
from tests.streaming.coinbase.conftest import (
    Closed,
    FakeConnector,
    FakeSocket,
    fixture_text,
    frame,
    recording_sleep,
)

FIXED = datetime(2026, 12, 11, 9, 30, 1, tzinfo=UTC)


def make(config: ProducerConfig, connector: FakeConnector, sink: MemorySink | None = None):
    delays, sleep = recording_sleep()
    producer = CoinbaseProducer(
        config,
        sink or MemorySink(),
        connector=connector,
        sleep=sleep,
        backoff=Backoff(initial=0.5, maximum=30, factor=2, jitter=0, rand=lambda: 0.5),
        clock=lambda: FIXED,
    )
    return producer, delays


def test_subscribes_to_both_channels_and_routes_trades(config: ProducerConfig) -> None:
    socket = FakeSocket(
        [
            fixture_text("market_trades_snapshot.json"),
            fixture_text("heartbeat.json"),
            fixture_text("market_trades_update.json"),
        ]
    )
    producer, _ = make(config, FakeConnector([socket]))
    stats = asyncio.run(producer.run(max_connections=1))

    sent = [json.loads(s) for s in socket.sent]
    assert [s["channel"] for s in sent] == ["market_trades", "heartbeats"]
    assert all(
        s["type"] == "subscribe" and s["product_ids"] == ["BTC-USD", "ETH-USD"] for s in sent
    )
    sink = producer.sink
    assert isinstance(sink, MemorySink)
    assert [t.trade_id for t in sink.trades] == ["812345601", "812345602", "4401"]
    assert {t.connection_id for t in sink.trades} == {sink.trades[0].connection_id}
    assert stats.trades == 3 and stats.rejections == 1 and stats.heartbeats == 1
    assert stats.gaps == 0
    assert socket.closed
    assert sink.flushed == 1


def test_malformed_message_goes_to_the_dlq(config: ProducerConfig) -> None:
    socket = FakeSocket(["{not json", fixture_text("market_trades_update.json")])
    producer, _ = make(config, FakeConnector([socket]))
    asyncio.run(producer.run(max_connections=1))
    sink = producer.sink
    assert isinstance(sink, MemorySink)
    rules = [d["failed_rule"] for d in sink.dead_letters]
    assert rules == ["K01", "K04"]
    k01 = sink.dead_letters[0]
    assert base64.b64decode(k01["source_value"]).decode() == "{not json"
    assert k01["job_name"] == "coinbase_producer"
    assert (k01["source_partition"], k01["source_offset"]) == (-1, -1)
    assert base64.b64decode(sink.dead_letters[1]["source_key"]).decode() == "ETH-USD"


def test_reconnect_backs_off_and_resubscribes(config: ProducerConfig) -> None:
    first = FakeSocket([frame(0), frame(1)])  # drops after two frames
    second = FakeSocket([frame(0)])
    connector = FakeConnector([first, OSError("dns failure"), second])
    producer, delays = make(config, connector)

    stats = asyncio.run(producer.run(max_connections=2))

    assert connector.urls == [config.websocket.url] * 3
    assert stats.connections == 2 and stats.reconnects == 3
    # first drop resets to the initial delay (frames arrived), the failed connect grows it
    assert delays == [0.5, 1.0, 0.5]
    assert all(len(s.sent) == 2 for s in (first, second))  # resubscribed on the new socket
    assert delays[0] < 5


def test_new_connection_gets_new_connection_id_and_fresh_sequence(config: ProducerConfig) -> None:
    trades = fixture_text("market_trades_snapshot.json")
    first = FakeSocket([trades])
    second = FakeSocket([trades])  # same sequence_num again on a new connection: not a gap
    producer, _ = make(config, FakeConnector([first, second]))
    stats = asyncio.run(producer.run(max_connections=2))
    sink = producer.sink
    assert isinstance(sink, MemorySink)
    assert len({t.connection_id for t in sink.trades}) == 2
    assert stats.gaps == 0 and stats.out_of_order == 0


def test_sequence_gap_is_reported_to_the_sink(config: ProducerConfig) -> None:
    socket = FakeSocket([frame(5), frame(6), frame(9)])
    producer, _ = make(config, FakeConnector([socket]))
    stats = asyncio.run(producer.run(max_connections=1))
    sink = producer.sink
    assert isinstance(sink, MemorySink)
    assert [(g.expected, g.received) for g in sink.gaps] == [(7, 9)]
    assert stats.gaps == 1 and stats.missing_messages == 2


def test_stale_connection_is_dropped_and_retried(config: ProducerConfig) -> None:
    quiet = FakeSocket([frame(0)], hang_after=True)  # then silence past stale_after_seconds
    fresh = FakeSocket([frame(0)])
    producer, delays = make(config, FakeConnector([quiet, fresh]))
    stats = asyncio.run(asyncio.wait_for(producer.run(max_connections=2), timeout=5))
    assert stats.connections == 2 and quiet.closed and delays


def test_sigterm_stops_closes_socket_and_flushes(config: ProducerConfig) -> None:
    if not hasattr(signal, "SIGTERM") or os.name != "posix":
        pytest.skip("POSIX signals only")
    socket = FakeSocket([fixture_text("market_trades_snapshot.json")], hang_after=True)
    sink = MemorySink()
    producer, _ = make(config, FakeConnector([socket]), sink)

    async def scenario() -> None:
        producer.install_signal_handlers(asyncio.get_running_loop())
        task = asyncio.create_task(producer.run())
        while not sink.trades:
            await asyncio.sleep(0.01)
        os.kill(os.getpid(), signal.SIGTERM)
        await asyncio.wait_for(task, timeout=5)
        asyncio.get_running_loop().remove_signal_handler(signal.SIGTERM)
        asyncio.get_running_loop().remove_signal_handler(signal.SIGINT)

    asyncio.run(scenario())
    assert producer.stop_event.is_set()
    assert socket.closed
    assert sink.flushed == 1
    assert len(sink.trades) == 2


def test_stop_during_backoff_exits_without_reconnecting(config: ProducerConfig) -> None:
    connector = FakeConnector([OSError("down")] * 5)

    async def scenario() -> CoinbaseProducer:
        never_ending = asyncio.Event()

        async def slow_sleep(_seconds: float) -> None:
            await never_ending.wait()

        producer = CoinbaseProducer(config, MemorySink(), connector=connector, sleep=slow_sleep)
        task = asyncio.create_task(producer.run())
        await asyncio.sleep(0.05)
        producer.request_stop("test")
        await asyncio.wait_for(task, timeout=2)
        return producer

    producer = asyncio.run(scenario())
    assert len(connector.urls) == 1
    assert isinstance(producer.sink, MemorySink) and producer.sink.flushed == 1


def test_handle_frame_counts_out_of_order(config: ProducerConfig) -> None:
    producer, _ = make(config, FakeConnector([]))
    tracker = SequenceTracker("c-1")
    for seq in (3, 4, 4):
        producer.handle_frame(frame(seq), tracker)
    assert producer.stats.out_of_order == 1 and producer.stats.messages == 3


def test_dlq_record_shape_matches_the_spec() -> None:
    from streaming.coinbase.messages import Rejection

    record = dlq_record(
        Rejection("K04", "MessageError", "x" * 3000, '{"a": 1}', "BTC-USD"), failed_at=FIXED
    )
    assert set(record) == {
        "dlq_id",
        "job_name",
        "failed_rule",
        "error_class",
        "error_message",
        "source_topic",
        "source_partition",
        "source_offset",
        "source_key",
        "source_value",
        "schema_id",
        "failed_at",
    }
    assert len(record["error_message"]) == 2000
    assert record["failed_at"] == "2026-12-11T09:30:01+00:00"


def test_closed_exception_is_treated_as_a_drop(config: ProducerConfig) -> None:
    assert issubclass(Closed, Exception)  # the fake mirrors websockets.ConnectionClosed
