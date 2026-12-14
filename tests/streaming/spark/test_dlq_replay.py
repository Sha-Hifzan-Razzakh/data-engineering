"""Dead-letter replay selection and production (no Kafka)."""

from __future__ import annotations

import base64
import json
from datetime import UTC, datetime
from typing import Any

import pytest

from streaming.spark import dlq_replay


def _letter(
    dlq_id: str, rule: str = "K01", offset: int = 5, topic: str = "e1bank.src.transaction"
) -> str:
    return json.dumps(
        {
            "dlq_id": dlq_id,
            "job_name": "cdc_to_silver",
            "failed_rule": rule,
            "error_class": "WireFormatError",
            "error_message": "magic byte is 110",
            "source_topic": topic,
            "source_partition": 0,
            "source_offset": offset,
            "source_key": base64.b64encode(b"k").decode(),
            "source_value": base64.b64encode(b"v").decode(),
            "schema_id": None,
            "failed_at": "2026-12-12T00:00:00.000Z",
        }
    )


class FakeProducer:
    def __init__(self) -> None:
        self.sent: list[tuple[str, Any, Any, Any]] = []

    def produce(self, topic: str, value: Any = None, key: Any = None, headers: Any = None) -> None:
        self.sent.append((topic, key, value, headers))

    def flush(self, timeout: float = 0) -> int:
        return 0


def test_parse_decodes_original_bytes() -> None:
    letter = dlq_replay.parse(_letter("a"))
    assert (letter.source_key, letter.source_value, letter.schema_id) == (b"k", b"v", None)


def test_select_filters_and_dedupes() -> None:
    letters = [
        dlq_replay.parse(x)
        for x in (_letter("a"), _letter("a"), _letter("b", "K02", 9), _letter("c", offset=50))
    ]
    assert [x.dlq_id for x in dlq_replay.select(letters, dlq_replay.Selection())] == ["a", "b", "c"]
    only_k01 = dlq_replay.Selection(rules=frozenset({"K01"}), max_source_offset=10)
    assert [x.dlq_id for x in dlq_replay.select(letters, only_k01)] == ["a"]
    assert [
        x.dlq_id for x in dlq_replay.select(letters, dlq_replay.Selection(dlq_ids=frozenset({"c"})))
    ] == ["c"]


def test_dry_run_sends_nothing() -> None:
    producer = FakeProducer()
    out = dlq_replay.replay([dlq_replay.parse(_letter("a"))], producer, execute=False)
    assert producer.sent == []
    assert out[0].topic == "e1bank.src.transaction"


def test_execute_sends_original_bytes_with_headers() -> None:
    producer = FakeProducer()
    dlq_replay.replay(
        [dlq_replay.parse(_letter("a"))], producer, target_topic="retry", execute=True
    )
    ((topic, key, value, headers),) = producer.sent
    assert (topic, key, value) == ("retry", b"k", b"v")
    assert dict(headers)["dlq_id"] == b"a"


def test_execute_without_producer_fails() -> None:
    with pytest.raises(ValueError):
        dlq_replay.replay([dlq_replay.parse(_letter("a"))], None, execute=True)


def test_to_outgoing_timestamp() -> None:
    msg = dlq_replay.to_outgoing(
        dlq_replay.parse(_letter("a")), now=datetime(2026, 12, 12, tzinfo=UTC)
    )
    assert dict(msg.headers)["dlq_replayed_at"] == b"2026-12-12T00:00:00+00:00"
