"""Reference consumer for ``alerts.notify`` (P4 tab, ADR-029; rule A01).

What a downstream team would run to receive alerts:

* each delivery is handled once per ``alert_id`` (the message id): a repeat that the
  publisher re-sent after a lost confirm is acknowledged without handling it again;
* a handler failure is retried: the message goes back on the queue (``nack`` with
  requeue) until it has failed ``max_attempts`` times (3), then it is rejected without
  requeue and the queue's dead-letter exchange ``alerts.dlx`` routes it to ``alerts.dead``.
  The attempt number comes from the quorum queue's ``x-delivery-count`` header; the
  queue's own ``x-delivery-limit`` (3) is a backstop if a consumer crashes mid-message;
* with a DSN, a handled alert gets ``gold.alert.delivered_at``; ``--dead`` drains
  ``alerts.dead`` and marks those alerts ``dead_lettered``.

    python -m streaming.alerts_consumer [--dead] [--max-messages N] [--fail-alert ID]
"""

from __future__ import annotations

import argparse
import json
import logging
import os
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, Protocol

log = logging.getLogger("streaming.alerts_consumer")

NOTIFY_QUEUE = "alerts.notify"
DEAD_QUEUE = "alerts.dead"
MAX_ATTEMPTS = 3

Handler = Callable[[dict[str, Any]], None]


class AckChannel(Protocol):
    """The acknowledgement calls this consumer makes on a ``pika`` channel."""

    def basic_ack(self, delivery_tag: int = ..., multiple: bool = ...) -> None: ...

    def basic_nack(
        self, delivery_tag: int = ..., multiple: bool = ..., requeue: bool = ...
    ) -> None: ...


def attempt_number(properties: Any) -> int:
    """1 for the first delivery; quorum queues count earlier returns in ``x-delivery-count``."""
    headers = getattr(properties, "headers", None) or {}
    try:
        return int(headers.get("x-delivery-count", 0)) + 1
    except (TypeError, ValueError):
        return 1


@dataclass
class AlertConsumer:
    """Handles ``alerts.notify`` deliveries: dedup, retry, dead-letter (pure logic)."""

    handler: Handler
    max_attempts: int = MAX_ATTEMPTS
    on_handled: Callable[[str], None] | None = None
    handled: set[str] = field(default_factory=set)
    outcomes: list[tuple[str, str]] = field(default_factory=list)  # (alert_id, outcome)
    # Failed attempts seen by this process; covers a broker that does not count returns.
    failures: dict[str, int] = field(default_factory=dict)

    def on_message(self, channel: AckChannel, method: Any, properties: Any, body: bytes) -> str:
        """Process one delivery; returns ``acked``, ``duplicate``, ``requeued`` or ``rejected``."""
        tag = int(method.delivery_tag)
        try:
            alert = json.loads(body)
            alert_id = str(getattr(properties, "message_id", None) or alert["alert_id"])
        except (ValueError, KeyError, TypeError) as exc:
            log.error("unreadable alert message, rejecting to dead letters: %s", exc)
            channel.basic_nack(delivery_tag=tag, requeue=False)
            return self._done("?", "rejected")
        if alert_id in self.handled:
            channel.basic_ack(delivery_tag=tag)
            return self._done(alert_id, "duplicate")
        attempt = max(attempt_number(properties), self.failures.get(alert_id, 0) + 1)
        try:
            self.handler(alert)
        except Exception as exc:
            self.failures[alert_id] = attempt
            if attempt < self.max_attempts:
                log.warning("alert %s attempt %d failed, requeued: %s", alert_id, attempt, exc)
                channel.basic_nack(delivery_tag=tag, requeue=True)
                return self._done(alert_id, "requeued")
            log.error("alert %s failed %d times, dead-lettering: %s", alert_id, attempt, exc)
            channel.basic_nack(delivery_tag=tag, requeue=False)
            return self._done(alert_id, "rejected")
        self.handled.add(alert_id)
        if self.on_handled:
            self.on_handled(alert_id)
        channel.basic_ack(delivery_tag=tag)
        return self._done(alert_id, "acked")

    def _done(self, alert_id: str, outcome: str) -> str:
        self.outcomes.append((alert_id, outcome))
        return outcome


def _log_handler(alert: dict[str, Any]) -> None:
    log.info(
        "ALERT %s %s account=%s occurrences=%s",
        alert.get("rule"),
        alert.get("severity"),
        alert.get("account_id"),
        alert.get("occurrences"),
    )


def failing_handler(fail_ids: set[str], inner: Handler = _log_handler) -> Handler:
    """Handler that raises for the given alert ids (used to prove dead-lettering)."""

    def _handle(alert: dict[str, Any]) -> None:
        if str(alert.get("alert_id")) in fail_ids:
            raise RuntimeError("simulated downstream failure")
        inner(alert)

    return _handle


def consume(
    url: str,
    queue: str,
    on_message: Callable[[Any, Any, Any, bytes], str],
    max_messages: int | None = None,
    idle_timeout_s: float = 10.0,
) -> int:
    """Consume until ``max_messages`` deliveries or ``idle_timeout_s`` without one."""
    import pika

    connection = pika.BlockingConnection(pika.URLParameters(url))
    seen = 0
    try:
        channel = connection.channel()
        channel.basic_qos(prefetch_count=1)
        for method, properties, body in channel.consume(queue, inactivity_timeout=idle_timeout_s):
            if method is None:
                break
            on_message(channel, method, properties, body or b"")
            seen += 1
            if max_messages is not None and seen >= max_messages:
                break
        channel.cancel()
    finally:
        if connection.is_open:
            connection.close()
    return seen


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument(
        "--url",
        default=os.environ.get("RABBITMQ_AMQP_URL", "amqp://e1bank:e1bank@localhost:5672/%2F"),
    )
    parser.add_argument("--dsn", default=os.environ.get("E1BANK_DSN"))
    parser.add_argument("--dead", action="store_true", help="drain alerts.dead and mark alerts")
    parser.add_argument("--max-messages", type=int, default=None)
    parser.add_argument("--idle-timeout", type=float, default=10.0)
    parser.add_argument("--fail-alert", action="append", default=[], help="alert id to fail")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(message)s")

    def _mark(update: Callable[[Any, str], bool]) -> Callable[[str], None] | None:
        if not args.dsn:
            return None

        def _apply(alert_id: str) -> None:
            import psycopg

            with psycopg.connect(args.dsn) as conn:
                update(conn, alert_id)

        return _apply

    from streaming.spark import pg_sink

    if args.dead:
        mark_dead = _mark(pg_sink.mark_dead_lettered)

        def _dead(channel: Any, method: Any, properties: Any, body: bytes) -> str:
            alert_id = str(getattr(properties, "message_id", None) or json.loads(body)["alert_id"])
            if mark_dead:
                mark_dead(alert_id)
            channel.basic_ack(delivery_tag=method.delivery_tag)
            log.info("dead-lettered alert %s", alert_id)
            return "dead"

        consume(args.url, DEAD_QUEUE, _dead, args.max_messages, args.idle_timeout)
        return 0

    consumer = AlertConsumer(
        handler=failing_handler(set(args.fail_alert)),
        on_handled=_mark(pg_sink.mark_delivered),
    )
    consume(args.url, NOTIFY_QUEUE, consumer.on_message, args.max_messages, args.idle_timeout)
    summary: dict[str, int] = {}
    for _, outcome in consumer.outcomes:
        summary[outcome] = summary.get(outcome, 0) + 1
    log.info(json.dumps({"consumer": NOTIFY_QUEUE, **summary}, sort_keys=True))
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())


__all__ = ["MAX_ATTEMPTS", "AlertConsumer", "attempt_number", "consume", "failing_handler", "main"]
