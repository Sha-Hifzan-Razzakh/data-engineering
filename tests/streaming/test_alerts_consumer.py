"""Reference alert consumer: dedup, retry with requeue, dead-letter after 3 attempts."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any

from streaming.alerts_consumer import AlertConsumer, attempt_number, failing_handler


@dataclass
class FakeChannel:
    acks: list[int] = field(default_factory=list)
    nacks: list[tuple[int, bool]] = field(default_factory=list)

    def basic_ack(self, delivery_tag: int = 0, multiple: bool = False) -> None:
        self.acks.append(delivery_tag)

    def basic_nack(
        self, delivery_tag: int = 0, multiple: bool = False, requeue: bool = True
    ) -> None:
        self.nacks.append((delivery_tag, requeue))


class FakeQueue:
    """A quorum queue in miniature: requeued messages come back with x-delivery-count + 1;
    after ``delivery_limit`` failed deliveries, or a reject without requeue, they go to dead."""

    def __init__(self, delivery_limit: int = 3) -> None:
        self.ready: list[tuple[dict[str, Any], int]] = []
        self.dead: list[dict[str, Any]] = []
        self.delivery_limit = delivery_limit

    def publish(self, alert: dict[str, Any]) -> None:
        self.ready.append((alert, 0))

    def drain(self, consumer: AlertConsumer) -> None:
        tag = 0
        while self.ready:
            alert, count = self.ready.pop(0)
            tag += 1
            channel = FakeChannel()
            props = SimpleNamespace(
                message_id=alert["alert_id"], headers={"x-delivery-count": count} if count else None
            )
            consumer.on_message(
                channel, SimpleNamespace(delivery_tag=tag), props, json.dumps(alert).encode()
            )
            if channel.acks:
                continue
            _, requeue = channel.nacks[-1]
            if requeue and count + 1 < self.delivery_limit + 1:
                self.ready.append((alert, count + 1))
            else:
                self.dead.append(alert)


def _alert(aid: str = "a" * 64) -> dict[str, Any]:
    return {
        "alert_id": aid,
        "rule": "LARGE_DEBIT",
        "severity": "high",
        "account_id": 7,
        "occurrences": 1,
    }


def test_attempt_number_reads_the_quorum_delivery_count() -> None:
    assert attempt_number(SimpleNamespace(headers=None)) == 1
    assert attempt_number(SimpleNamespace(headers={"x-delivery-count": 2})) == 3
    assert attempt_number(SimpleNamespace(headers={"x-delivery-count": "bad"})) == 1


def test_handled_alert_is_acked_once_and_a_repeat_is_not_handled_again() -> None:
    handled: list[str] = []
    marked: list[str] = []
    consumer = AlertConsumer(
        handler=lambda a: handled.append(a["alert_id"]), on_handled=marked.append
    )
    q = FakeQueue()
    q.publish(_alert())
    q.publish(_alert())  # publisher re-sent after a lost confirm
    q.drain(consumer)
    assert handled == ["a" * 64]
    assert marked == ["a" * 64]
    assert [o for _, o in consumer.outcomes] == ["acked", "duplicate"]
    assert q.dead == []


def test_consumer_rejecting_three_times_sends_the_alert_to_dead_letters() -> None:
    bad, good = "b" * 64, "c" * 64
    consumer = AlertConsumer(handler=failing_handler({bad}))
    q = FakeQueue()
    q.publish(_alert(bad))
    q.publish(_alert(good))
    q.drain(consumer)
    outcomes = [o for aid, o in consumer.outcomes if aid == bad]
    assert outcomes == ["requeued", "requeued", "rejected"]
    assert [a["alert_id"] for a in q.dead] == [bad]
    assert (good, "acked") in consumer.outcomes


def test_unreadable_message_is_rejected_without_requeue() -> None:
    consumer = AlertConsumer(handler=lambda a: None)
    channel = FakeChannel()
    out = consumer.on_message(
        channel,
        SimpleNamespace(delivery_tag=9),
        SimpleNamespace(message_id=None, headers=None),
        b"not json",
    )
    assert out == "rejected"
    assert channel.nacks == [(9, False)]


def test_attempts_are_counted_in_process_when_the_broker_sends_no_delivery_count() -> None:
    bad = "d" * 64
    consumer = AlertConsumer(handler=failing_handler({bad}))
    props = SimpleNamespace(message_id=bad, headers=None)
    nacks: list[bool] = []
    for tag in (1, 2, 3):
        channel = FakeChannel()
        consumer.on_message(
            channel, SimpleNamespace(delivery_tag=tag), props, json.dumps(_alert(bad)).encode()
        )
        nacks.append(channel.nacks[-1][1])
    assert nacks == [True, True, False]
    assert [o for _, o in consumer.outcomes] == ["requeued", "requeued", "rejected"]
