"""Alert publishing: confirmed ids only, routing keys from config, JSON bodies."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from streaming.spark import rabbit
from streaming.spark.alert_config import load_config


@dataclass
class FakeChannel:
    fail_ids: set[str] = field(default_factory=set)
    sent: list[dict[str, Any]] = field(default_factory=list)

    def basic_publish(
        self,
        exchange: str,
        routing_key: str,
        body: bytes,
        properties: Any = None,
        mandatory: bool = False,
    ) -> None:
        payload = json.loads(body)
        if payload["alert_id"] in self.fail_ids:
            raise RuntimeError("broker nack")
        self.sent.append(
            {"exchange": exchange, "routing_key": routing_key, "mandatory": mandatory, **payload}
        )


def _alert(aid: str, rule: str = "LARGE_DEBIT", severity: str = "high") -> dict[str, Any]:
    return {
        "alert_id": aid,
        "rule": rule,
        "severity": severity,
        "account_id": 7,
        "amount_aed": Decimal("6000.50"),
        "first_event_ts": datetime(2026, 12, 12, 10, 1, tzinfo=UTC),
        "occurrences": 1,
    }


def test_only_confirmed_alerts_are_returned_and_failures_stay_pending() -> None:
    config = load_config()
    channel = FakeChannel(fail_ids={"x" * 64})
    confirmed = rabbit.publish(
        [_alert("a" * 64), _alert("x" * 64), _alert("b" * 64, "LOAN_IN_DEBT")],
        channel,
        config,
        props=lambda a: None,
    )
    assert confirmed == ["a" * 64, "b" * 64]
    assert [m["routing_key"] for m in channel.sent] == [
        "alert.large_debit.high",
        "alert.loan_in_debt.high",
    ]
    assert all(m["exchange"] == "alerts" and m["mandatory"] for m in channel.sent)


def test_message_body_is_json_with_decimal_strings_and_iso_times() -> None:
    body = json.loads(rabbit.message_body(_alert("a" * 64)))
    assert body["amount_aed"] == "6000.50"
    assert body["first_event_ts"] == "2026-12-12T10:01:00+00:00"


def test_properties_are_persistent_with_alert_id_as_message_id() -> None:
    import pytest

    pika = pytest.importorskip("pika")
    props = rabbit.properties(_alert("a" * 64))
    assert props.delivery_mode == pika.DeliveryMode.Persistent.value
    assert props.message_id == "a" * 64
    assert props.content_type == "application/json"
