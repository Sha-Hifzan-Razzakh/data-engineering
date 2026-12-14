from __future__ import annotations

import json
from datetime import UTC, datetime
from decimal import Decimal

import pytest

from streaming.coinbase.messages import (
    MessageError,
    parse_message,
    parse_timestamp,
    subscribe_messages,
)
from tests.streaming.coinbase.conftest import fixture_text

RECEIVED = datetime(2026, 12, 11, 9, 30, 1, tzinfo=UTC)


def test_recorded_snapshot_yields_one_avro_record_per_trade() -> None:
    parsed = parse_message(
        fixture_text("market_trades_snapshot.json"), connection_id="c-1", received_ts=RECEIVED
    )
    assert parsed.channel == "market_trades"
    assert parsed.sequence_num == 1
    assert not parsed.rejections
    first, second = (t.to_avro() for t in parsed.trades)
    assert first == {
        "trade_id": "812345601",
        "product_id": "BTC-USD",
        "price": Decimal("98765.43000000"),
        "size": Decimal("0.0051230000"),
        "maker_side": "BUY",
        "trade_ts": datetime(2026, 12, 11, 9, 29, 59, 123456, tzinfo=UTC),
        "message_ts": datetime(2026, 12, 11, 9, 30, 0, 396251, tzinfo=UTC),
        "received_ts": RECEIVED,
        "sequence_num": 1,
        "event_type": "snapshot",
        "connection_id": "c-1",
    }
    assert second["maker_side"] == "SELL"
    assert second["trade_ts"] == datetime(2026, 12, 11, 9, 29, 59, 500000, tzinfo=UTC)


def test_bad_trade_is_rejected_without_dropping_the_rest() -> None:
    parsed = parse_message(
        fixture_text("market_trades_update.json"), connection_id="c-1", received_ts=RECEIVED
    )
    assert [t.trade_id for t in parsed.trades] == ["4401"]
    assert parsed.trades[0].event_type == "update"
    (rejection,) = parsed.rejections
    assert rejection.rule == "K04"
    assert "price must be above zero" in rejection.error_message
    assert rejection.product_id == "ETH-USD"
    assert json.loads(rejection.raw)["trade_id"] == "4402"


def test_heartbeat_carries_sequence_but_no_trades() -> None:
    parsed = parse_message(
        fixture_text("heartbeat.json"), connection_id="c-1", received_ts=RECEIVED
    )
    assert parsed.channel == "heartbeats"
    assert parsed.sequence_num == 2
    assert parsed.trades == [] and parsed.rejections == []


@pytest.mark.parametrize(
    "raw",
    [
        "not json",
        "[1, 2]",
        json.dumps({"type": "error", "message": "failure to subscribe"}),
        json.dumps({"channel": "market_trades", "timestamp": "2026-12-11T09:30:00Z"}),
        json.dumps(
            {"channel": "market_trades", "sequence_num": 4, "timestamp": "2026-12-11T09:30:00Z"}
        ),
    ],
)
def test_unusable_frames_raise_k01(raw: str) -> None:
    with pytest.raises(MessageError) as exc:
        parse_message(raw, connection_id="c-1", received_ts=RECEIVED)
    assert exc.value.rule == "K01"


@pytest.mark.parametrize(
    ("trade", "fragment"),
    [
        (
            {
                "product_id": "BTC-USD",
                "price": "1",
                "size": "1",
                "side": "BUY",
                "time": "2026-12-11T09:30:00Z",
            },
            "missing fields: trade_id",
        ),
        (
            {
                "trade_id": "1",
                "product_id": "BTC-USD",
                "price": "1",
                "size": "-2",
                "side": "BUY",
                "time": "2026-12-11T09:30:00Z",
            },
            "size must be above zero",
        ),
        (
            {
                "trade_id": "1",
                "product_id": "BTC-USD",
                "price": "abc",
                "size": "1",
                "side": "BUY",
                "time": "2026-12-11T09:30:00Z",
            },
            "price is not a number",
        ),
        (
            {
                "trade_id": "1",
                "product_id": "BTC-USD",
                "price": "1",
                "size": "1",
                "side": "HOLD",
                "time": "2026-12-11T09:30:00Z",
            },
            "side must be BUY or SELL",
        ),
        (
            {
                "trade_id": "1",
                "product_id": "BTC-USD",
                "price": "1",
                "size": "1",
                "side": "BUY",
                "time": "yesterday",
            },
            "bad timestamp",
        ),
        (
            {
                "trade_id": "1",
                "product_id": "BTC-USD",
                "price": "12345678901.5",
                "size": "1",
                "side": "BUY",
                "time": "2026-12-11T09:30:00Z",
            },
            "exceeds decimal(18,8)",
        ),
    ],
)
def test_trade_validation_k04(trade: dict[str, str], fragment: str) -> None:
    raw = json.dumps(
        {
            "channel": "market_trades",
            "timestamp": "2026-12-11T09:30:00Z",
            "sequence_num": 9,
            "events": [{"type": "update", "trades": [trade]}],
        }
    )
    parsed = parse_message(raw, connection_id="c-1", received_ts=RECEIVED)
    assert parsed.trades == []
    assert parsed.rejections[0].rule == "K04"
    assert fragment in parsed.rejections[0].error_message


def test_lowercase_side_is_normalised() -> None:
    raw = json.dumps(
        {
            "channel": "market_trades",
            "timestamp": "2026-12-11T09:30:00Z",
            "sequence_num": 9,
            "events": [
                {
                    "type": "update",
                    "trades": [
                        {
                            "trade_id": "1",
                            "product_id": "BTC-USD",
                            "price": "1",
                            "size": "1",
                            "side": "buy",
                            "time": "2026-12-11T09:30:00Z",
                        }
                    ],
                }
            ],
        }
    )
    assert parse_message(raw, connection_id="c", received_ts=RECEIVED).trades[0].maker_side == "BUY"


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("2026-12-11T09:30:00Z", datetime(2026, 12, 11, 9, 30, tzinfo=UTC)),
        ("2026-12-11T09:30:00.123456789Z", datetime(2026, 12, 11, 9, 30, 0, 123456, tzinfo=UTC)),
        ("2026-12-11T13:30:00.5+04:00", datetime(2026, 12, 11, 9, 30, 0, 500000, tzinfo=UTC)),
    ],
)
def test_parse_timestamp(value: str, expected: datetime) -> None:
    assert parse_timestamp(value) == expected


def test_one_subscribe_frame_per_channel() -> None:
    frames = [
        json.loads(f) for f in subscribe_messages(("BTC-USD",), ("market_trades", "heartbeats"))
    ]
    assert frames == [
        {"type": "subscribe", "product_ids": ["BTC-USD"], "channel": "market_trades"},
        {"type": "subscribe", "product_ids": ["BTC-USD"], "channel": "heartbeats"},
    ]


def test_records_match_the_avro_schema() -> None:
    fastavro = pytest.importorskip("fastavro")
    import io
    from pathlib import Path

    schema = fastavro.parse_schema(
        json.loads(Path("streaming/schemas/coinbase_trade.avsc").read_text())
    )
    parsed = parse_message(
        fixture_text("market_trades_snapshot.json"),
        connection_id="2b7c3f8e-4a7d-4c1e-9a52-6f1f0f0e8d11",
        received_ts=RECEIVED,
    )
    buf = io.BytesIO()
    fastavro.writer(buf, schema, [t.to_avro() for t in parsed.trades])
    buf.seek(0)
    back = list(fastavro.reader(buf))
    assert back[0]["price"] == Decimal("98765.43000000")
    assert back[1]["trade_ts"] == datetime(2026, 12, 11, 9, 29, 59, 500000, tzinfo=UTC)
