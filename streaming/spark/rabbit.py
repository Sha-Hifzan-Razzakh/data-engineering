"""Publish alerts to RabbitMQ (P4 tab, ADR-029).

Alerts are written to ``gold.alert`` as ``pending`` in the batch transaction, then
published to the ``alerts`` exchange with persistent delivery and publisher confirms.
Only confirmed alerts become ``sent``; anything not confirmed stays ``pending`` and is sent
again by the next batch (at-least-once). The message id is the ``alert_id``, so consumers
drop a repeat they already handled.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Protocol

from streaming.spark.alert_config import AlertConfig

log = logging.getLogger("streaming.spark.rabbit")

CONTENT_TYPE = "application/json"


class Channel(Protocol):
    """The part of ``pika``'s ``BlockingChannel`` this module uses."""

    def basic_publish(
        self,
        exchange: str,
        routing_key: str,
        body: bytes,
        properties: Any = ...,
        mandatory: bool = ...,
    ) -> None: ...


def _default(value: Any) -> Any:
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    raise TypeError(f"not JSON serialisable: {type(value).__name__}")


def message_body(alert: Mapping[str, Any]) -> bytes:
    """The alert as a JSON message body (decimals as strings, timestamps as ISO 8601)."""
    return json.dumps(dict(alert), default=_default, sort_keys=True).encode()


def properties(alert: Mapping[str, Any]) -> Any:
    """Persistent delivery, JSON content type, ``message_id`` = ``alert_id``."""
    import pika

    return pika.BasicProperties(
        content_type=CONTENT_TYPE,
        delivery_mode=pika.DeliveryMode.Persistent,
        message_id=str(alert["alert_id"]),
        type=str(alert["rule"]),
        headers={"rule": str(alert["rule"]), "severity": str(alert["severity"])},
    )


def publish(
    alerts: Sequence[Mapping[str, Any]],
    channel: Channel,
    config: AlertConfig,
    props: Any = properties,
) -> list[str]:
    """Publish each alert; returns the ids the broker confirmed.

    With confirms on (``confirm_delivery``) ``basic_publish`` raises when the broker nacks
    or the message cannot be routed; that alert stays pending and the rest still go out.
    """
    confirmed: list[str] = []
    for alert in alerts:
        rule = config.by_id.get(str(alert["rule"]))
        routing_key = (
            rule.routing_key(config.routing_key_template)
            if rule
            else f"alert.{str(alert['rule']).lower()}.{alert['severity']}"
        )
        try:
            channel.basic_publish(
                exchange=config.exchange,
                routing_key=routing_key,
                body=message_body(alert),
                properties=props(alert),
                mandatory=True,
            )
        except Exception as exc:
            log.warning("alert %s not confirmed, stays pending: %s", alert["alert_id"], exc)
            continue
        confirmed.append(str(alert["alert_id"]))
    return confirmed


@contextmanager
def open_channel(url: str) -> Iterator[Any]:
    """Blocking connection with publisher confirms on."""
    import pika

    connection = pika.BlockingConnection(pika.URLParameters(url))
    try:
        channel = connection.channel()
        channel.confirm_delivery()
        yield channel
    finally:
        if connection.is_open:
            connection.close()


__all__ = ["CONTENT_TYPE", "Channel", "message_body", "open_channel", "properties", "publish"]
