"""Parse Coinbase Advanced Trade websocket messages into flat trade records.

One market_trades message carries `events[]`, each with a `type` (snapshot or update) and a
`trades[]` list; each trade becomes one record shaped like streaming/schemas/coinbase_trade.avsc.
Validation follows the P4 rules: K01 (message can't be parsed) and K04 (price or size not above
zero, or a field missing or malformed). Bad trades are returned as rejections, never raised, so
one bad trade doesn't drop the rest of its message.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from typing import Any

PRICE_SCALE = 8  # decimal(18,8)
PRICE_PRECISION = 18
SIZE_SCALE = 10  # decimal(28,10)
SIZE_PRECISION = 28
SIDES = frozenset({"BUY", "SELL"})
EVENT_TYPES = frozenset({"snapshot", "update"})

_TS = re.compile(
    r"^(?P<base>\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2})"
    r"(?:\.(?P<frac>\d+))?"
    r"(?P<tz>Z|[+-]\d{2}:?\d{2})?$"
)


class MessageError(ValueError):
    """A message or trade failed parsing or validation; `rule` is K01 or K04."""

    def __init__(self, rule: str, message: str) -> None:
        super().__init__(message)
        self.rule = rule


def parse_timestamp(value: Any) -> datetime:
    """Parse an RFC 3339 timestamp with up to nanosecond precision into an aware UTC datetime."""
    if not isinstance(value, str):
        raise MessageError("K04", f"timestamp is not a string: {value!r}")
    m = _TS.match(value.strip())
    if not m:
        raise MessageError("K04", f"bad timestamp: {value!r}")
    frac = (m.group("frac") or "0")[:6].ljust(6, "0")  # Python keeps microseconds
    tz = m.group("tz") or "Z"
    tz = "+00:00" if tz == "Z" else (tz if ":" in tz else f"{tz[:3]}:{tz[3:]}")
    parsed = datetime.fromisoformat(f"{m.group('base').replace(' ', 'T')}.{frac}{tz}")
    return parsed.astimezone(UTC)


def _decimal(value: Any, name: str, scale: int, precision: int) -> Decimal:
    try:
        number = Decimal(str(value))
    except (InvalidOperation, ValueError) as exc:
        raise MessageError("K04", f"{name} is not a number: {value!r}") from exc
    if not number.is_finite() or number <= 0:
        raise MessageError("K04", f"{name} must be above zero: {value!r}")
    quantised = number.quantize(Decimal(1).scaleb(-scale))
    if len(quantised.as_tuple().digits) > precision:
        raise MessageError("K04", f"{name} exceeds decimal({precision},{scale}): {value!r}")
    return quantised


@dataclass(frozen=True)
class TradeRecord:
    """One trade, matching the Avro record on market.coinbase.trades (key product_id)."""

    trade_id: str
    product_id: str
    price: Decimal
    size: Decimal
    maker_side: str
    trade_ts: datetime
    message_ts: datetime
    received_ts: datetime
    sequence_num: int
    event_type: str
    connection_id: str

    def to_avro(self) -> dict[str, Any]:
        return {
            "trade_id": self.trade_id,
            "product_id": self.product_id,
            "price": self.price,
            "size": self.size,
            "maker_side": self.maker_side,
            "trade_ts": self.trade_ts,
            "message_ts": self.message_ts,
            "received_ts": self.received_ts,
            "sequence_num": self.sequence_num,
            "event_type": self.event_type,
            "connection_id": self.connection_id,
        }


@dataclass(frozen=True)
class Rejection:
    """A trade or whole message that failed; becomes one e1bank.dlq record."""

    rule: str
    error_class: str
    error_message: str
    raw: str
    product_id: str | None = None


@dataclass
class ParsedMessage:
    channel: str
    sequence_num: int | None
    message_ts: datetime | None
    trades: list[TradeRecord] = field(default_factory=list)
    rejections: list[Rejection] = field(default_factory=list)


def _trade(
    item: Any,
    *,
    event_type: str,
    message_ts: datetime,
    received_ts: datetime,
    sequence_num: int,
    connection_id: str,
) -> TradeRecord:
    if not isinstance(item, dict):
        raise MessageError("K04", f"trade is not an object: {item!r}")
    missing = [
        k for k in ("trade_id", "product_id", "price", "size", "side", "time") if k not in item
    ]
    if missing:
        raise MessageError("K04", f"trade missing fields: {', '.join(missing)}")
    side = str(item["side"]).upper()
    if side not in SIDES:
        raise MessageError("K04", f"side must be BUY or SELL: {item['side']!r}")
    return TradeRecord(
        trade_id=str(item["trade_id"]),
        product_id=str(item["product_id"]),
        price=_decimal(item["price"], "price", PRICE_SCALE, PRICE_PRECISION),
        size=_decimal(item["size"], "size", SIZE_SCALE, SIZE_PRECISION),
        maker_side=side,
        trade_ts=parse_timestamp(item["time"]),
        message_ts=message_ts,
        received_ts=received_ts,
        sequence_num=sequence_num,
        event_type=event_type,
        connection_id=connection_id,
    )


def parse_message(raw: str | bytes, *, connection_id: str, received_ts: datetime) -> ParsedMessage:
    """Parse one websocket frame. Raises MessageError (K01) only when the frame is unusable."""
    text = raw.decode("utf-8", errors="replace") if isinstance(raw, bytes) else raw
    try:
        data = json.loads(text)
    except json.JSONDecodeError as exc:
        raise MessageError("K01", f"not JSON: {exc.msg}") from exc
    if not isinstance(data, dict):
        raise MessageError("K01", "message is not a JSON object")
    channel = str(data.get("channel") or data.get("type") or "")
    if channel == "error" or data.get("type") == "error":
        raise MessageError("K01", f"server error: {data.get('message', text[:200])}")
    seq_raw = data.get("sequence_num")
    sequence_num = (
        int(seq_raw) if isinstance(seq_raw, int) and not isinstance(seq_raw, bool) else None
    )
    message_ts = parse_timestamp(data["timestamp"]) if "timestamp" in data else None
    parsed = ParsedMessage(channel=channel, sequence_num=sequence_num, message_ts=message_ts)
    if channel != "market_trades":
        return parsed
    if sequence_num is None or message_ts is None:
        raise MessageError("K01", "market_trades message without sequence_num or timestamp")
    events = data.get("events")
    if not isinstance(events, list):
        raise MessageError("K01", "market_trades message without an events list")
    for event in events:
        event_type = str(event.get("type", "")) if isinstance(event, dict) else ""
        trades = event.get("trades") if isinstance(event, dict) else None
        if event_type not in EVENT_TYPES or not isinstance(trades, list):
            parsed.rejections.append(
                Rejection(
                    "K01", "MessageError", f"bad event: {str(event)[:200]}", json.dumps(event)
                )
            )
            continue
        for item in trades:
            try:
                parsed.trades.append(
                    _trade(
                        item,
                        event_type=event_type,
                        message_ts=message_ts,
                        received_ts=received_ts,
                        sequence_num=sequence_num,
                        connection_id=connection_id,
                    )
                )
            except MessageError as exc:
                product = item.get("product_id") if isinstance(item, dict) else None
                parsed.rejections.append(
                    Rejection(exc.rule, type(exc).__name__, str(exc), json.dumps(item), product)
                )
    return parsed


def subscribe_messages(products: tuple[str, ...], channels: tuple[str, ...]) -> list[str]:
    """One subscribe frame per channel, as the Advanced Trade feed expects."""
    return [
        json.dumps({"type": "subscribe", "product_ids": list(products), "channel": channel})
        for channel in channels
    ]
