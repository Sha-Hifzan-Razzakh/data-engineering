"""Confluent wire format and Debezium decoding (no Spark)."""

from __future__ import annotations

import pickle
from typing import Any

import pytest

from tests.streaming.spark.conftest import KEY_ID, VALUE_ID, row

pytest.importorskip("fastavro")

from streaming.spark import wire


def test_header_round_trip() -> None:
    framed = wire.frame(42, b"body")
    assert wire.parse_header(framed) == (42, b"body")
    assert wire.schema_id_of(framed) == 42


@pytest.mark.parametrize("data", [b"", b"\x00\x00", b"\x01\x00\x00\x00\x01abc", b"not avro"])
def test_bad_header_is_wire_format_error(data: bytes) -> None:
    with pytest.raises(wire.WireFormatError):
        wire.parse_header(data)
    assert wire.schema_id_of(data) is None


def test_decode_create_event(encode: Any, provider: Any) -> None:
    key, value = encode(5, "c", 100, after=row(5, amount="12.50"))
    status, err_cls, _, sid, key_fields, op, lsn, _, after, before = wire.decode_change(
        key, value, provider
    )
    assert (status, err_cls, sid, op, lsn) == ("ok", None, VALUE_ID, "c", 100)
    assert key_fields == {"trans_id": "5"}
    assert after["trans_date"] == "2021-01-01"  # io.debezium.time.Date days → ISO date
    assert after["amount"] == "12.50"  # precise decimal → plain text
    assert after["bank"] == ""  # blank kept; the silver cast turns it into null
    assert before == {}


def test_decode_tombstone(encode: Any, provider: Any) -> None:
    key, value = encode(5, None, None)
    decoded = wire.decode_change(key, value, provider)
    assert decoded[0] == "tombstone"
    assert decoded[3] == KEY_ID
    assert decoded[4] == {"trans_id": "5"}


def test_garbage_value_is_k01_error_not_exception(encode: Any, provider: Any) -> None:
    key, _ = encode(5, None, None)
    decoded = wire.decode_change(key, b"not avro at all", provider)
    assert decoded[0] == "error"
    assert decoded[1] == "WireFormatError"


def test_unknown_schema_id_is_error(encode: Any, provider: Any) -> None:
    key, _ = encode(5, None, None)
    decoded = wire.decode_change(key, wire.frame(999, b"\x00"), provider)
    assert decoded[0] == "error"
    assert decoded[1] == "UnknownSchemaError"
    assert decoded[3] == 999


def test_truncated_body_is_error(encode: Any, provider: Any) -> None:
    key, value = encode(5, "c", 100, after=row(5))
    assert value is not None
    decoded = wire.decode_change(key, value[:12], provider)
    assert decoded[0] == "error"


def test_fetch_schemas_records_missing_ids() -> None:
    raw = {1: '{"type": "string"}'}
    prov = wire.fetch_schemas([1, 2, 1], raw.get)
    assert prov.raw == raw
    assert prov.missing == frozenset({2})


def test_provider_pickles_without_parsed_cache(provider: Any) -> None:
    provider.get(VALUE_ID)  # fills the parsed cache
    copy = pickle.loads(pickle.dumps(provider))
    assert copy.raw == provider.raw
    assert copy.get(VALUE_ID).parsed is not None
