"""Confluent wire-format decoding for Debezium Avro events (pure Python, no Spark).

Decision (documented in the PR): the Spark built-in ``from_avro`` only reads plain Avro,
not the Confluent wire format (magic byte ``0`` + 4-byte big-endian schema id + Avro body),
and pinning one "latest" schema breaks when Debezium registers a new version. So each
micro-batch reads the schema ids it actually contains, fetches those writer schemas from
the registry once on the driver, and decodes every message with *its own* writer schema
using fastavro inside a Python UDF. Row values come back as strings in a map; the typed
casts happen in Spark (see ``transform.py``), so a bad value becomes a K02 dead letter
instead of a crash.
"""

from __future__ import annotations

import base64
import io
import json
import struct
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any

MAGIC_BYTE = 0
HEADER_LEN = 5
EPOCH = date(1970, 1, 1)

# Debezium semantic types that arrive as plain Avro ints/longs (time.precision.mode=adaptive).
DATE_TYPES = {"io.debezium.time.Date", "org.apache.kafka.connect.data.Date"}
MILLIS_TS_TYPES = {"io.debezium.time.Timestamp", "org.apache.kafka.connect.data.Timestamp"}
MICROS_TS_TYPES = {"io.debezium.time.MicroTimestamp"}
NANOS_TS_TYPES = {"io.debezium.time.NanoTimestamp"}


class WireFormatError(ValueError):
    """The bytes are not a Confluent-framed Avro message (rule K01)."""


class UnknownSchemaError(LookupError):
    """The message names a schema id the registry doesn't know (rule K01)."""


def parse_header(data: bytes) -> tuple[int, bytes]:
    """Split a Confluent-framed message into ``(schema_id, avro_body)``."""
    if len(data) < HEADER_LEN:
        raise WireFormatError(f"message is {len(data)} bytes, shorter than the 5-byte header")
    if data[0] != MAGIC_BYTE:
        raise WireFormatError(f"magic byte is {data[0]}, expected {MAGIC_BYTE}")
    (schema_id,) = struct.unpack(">I", data[1:HEADER_LEN])
    return int(schema_id), data[HEADER_LEN:]


def frame(schema_id: int, body: bytes) -> bytes:
    """Build a Confluent-framed message (used by tests and the DLQ replay checks)."""
    return bytes([MAGIC_BYTE]) + struct.pack(">I", schema_id) + body


def schema_id_of(data: bytes | None) -> int | None:
    """Schema id of a framed message, or ``None`` when the bytes aren't framed."""
    if data is None:
        return None
    try:
        return parse_header(data)[0]
    except WireFormatError:
        return None


@dataclass
class SchemaEntry:
    """A parsed writer schema plus the Debezium semantic type of every row field."""

    parsed: Any
    field_types: dict[str, dict[str, str]]  # record full name -> field -> connect.name


def _walk_records(node: Any, namespace: str | None, out: dict[str, dict[str, Any]]) -> None:
    if isinstance(node, list):
        for item in node:
            _walk_records(item, namespace, out)
        return
    if not isinstance(node, dict):
        return
    kind = node.get("type")
    if kind == "record":
        name = str(node["name"])
        ns = node.get("namespace", namespace)
        full = name if "." in name or not ns else f"{ns}.{name}"
        out[full] = node
        for fld in node.get("fields", []):
            _walk_records(fld.get("type"), ns, out)
    elif isinstance(kind, (dict, list)):
        _walk_records(kind, namespace, out)


def _semantic_type(field_type: Any) -> str | None:
    """``connect.name`` (or Avro ``logicalType``) of a field, looking through nullable unions."""
    candidates = field_type if isinstance(field_type, list) else [field_type]
    for cand in candidates:
        if isinstance(cand, dict):
            name = cand.get("connect.name") or cand.get("logicalType")
            if name:
                return str(name)
    return None


def build_entry(raw_schema: str | Mapping[str, Any]) -> SchemaEntry:
    """Parse a registry schema string and index the semantic type of every record field."""
    from fastavro import parse_schema

    schema = json.loads(raw_schema) if isinstance(raw_schema, str) else dict(raw_schema)
    records: dict[str, dict[str, Any]] = {}
    _walk_records(schema, schema.get("namespace"), records)
    field_types: dict[str, dict[str, str]] = {}
    for full, rec in records.items():
        types: dict[str, str] = {}
        for fld in rec.get("fields", []):
            sem = _semantic_type(fld.get("type"))
            if sem:
                types[str(fld["name"])] = sem
        field_types[full] = types
    return SchemaEntry(parsed=parse_schema(schema), field_types=field_types)


@dataclass
class StaticSchemaProvider:
    """Writer schemas fetched once per micro-batch on the driver, shipped to the UDF.

    Picklable, so the decode UDF's closure carries it to Python workers. Ids listed in
    ``missing`` were not found in the registry; messages using them become K01 dead letters.
    """

    raw: dict[int, str]
    missing: frozenset[int] = frozenset()
    _parsed: dict[int, SchemaEntry] = field(default_factory=dict, repr=False)

    def get(self, schema_id: int) -> SchemaEntry:
        entry = self._parsed.get(schema_id)
        if entry is None:
            raw = self.raw.get(schema_id)
            if raw is None:
                raise UnknownSchemaError(f"schema id {schema_id} not found in the registry")
            entry = build_entry(raw)
            self._parsed[schema_id] = entry
        return entry

    def __getstate__(self) -> dict[str, Any]:  # don't pickle parsed fastavro objects
        return {"raw": self.raw, "missing": self.missing}

    def __setstate__(self, state: dict[str, Any]) -> None:
        self.raw = state["raw"]
        self.missing = state["missing"]
        self._parsed = {}


def fetch_schemas(
    schema_ids: Iterable[int], fetch: Callable[[int], str | None]
) -> StaticSchemaProvider:
    """Fetch every id once; ids the registry doesn't know are recorded as missing."""
    raw: dict[int, str] = {}
    missing: set[int] = set()
    for sid in sorted(set(schema_ids)):
        text = fetch(sid)
        if text is None:
            missing.add(sid)
        else:
            raw[sid] = text
    return StaticSchemaProvider(raw=raw, missing=frozenset(missing))


def registry_fetcher(registry_url: str, timeout_s: float = 10.0) -> Callable[[int], str | None]:
    """``GET /schemas/ids/{id}`` against the Confluent schema registry."""
    import httpx

    def fetch(schema_id: int) -> str | None:
        resp = httpx.get(f"{registry_url.rstrip('/')}/schemas/ids/{schema_id}", timeout=timeout_s)
        if resp.status_code == 404:
            return None
        resp.raise_for_status()
        return str(resp.json()["schema"])

    return fetch


def _to_text(value: Any, semantic: str | None) -> str | None:
    """Normalise one Avro value to the string Spark will cast from."""
    if value is None:
        return None
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int) and semantic:
        if semantic in DATE_TYPES:
            return (EPOCH + timedelta(days=value)).isoformat()
        if semantic in MILLIS_TS_TYPES:
            return datetime.fromtimestamp(value / 1_000, tz=UTC).isoformat()
        if semantic in MICROS_TS_TYPES:
            return datetime.fromtimestamp(value / 1_000_000, tz=UTC).isoformat()
        if semantic in NANOS_TS_TYPES:
            return datetime.fromtimestamp(value / 1_000_000_000, tz=UTC).isoformat()
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, (bytes, bytearray)):
        return base64.b64encode(bytes(value)).decode("ascii")
    if isinstance(value, (dict, list)):
        return json.dumps(value, default=str, sort_keys=True)
    return str(value)


def _flatten(record: Mapping[str, Any] | None, types: Mapping[str, str]) -> dict[str, str | None]:
    if record is None:
        return {}
    return {k: _to_text(v, types.get(k)) for k, v in record.items()}


def _row_types(entry: SchemaEntry, suffix: str) -> dict[str, str]:
    """Semantic types of the Debezium row record named ``*.Value`` (or ``*.Key``)."""
    for full, types in entry.field_types.items():
        if full.endswith(suffix):
            return types
    return {}


def decode(data: bytes, provider: StaticSchemaProvider) -> tuple[int, dict[str, Any]]:
    """Decode one framed message to ``(schema_id, record)`` with its own writer schema."""
    from fastavro import schemaless_reader

    schema_id, body = parse_header(data)
    entry = provider.get(schema_id)
    try:
        record = schemaless_reader(io.BytesIO(body), entry.parsed, None)
    except Exception as exc:  # truncated or corrupt body
        raise WireFormatError(f"Avro body does not match schema {schema_id}: {exc}") from exc
    if not isinstance(record, dict):
        raise WireFormatError(
            f"schema {schema_id} decoded to {type(record).__name__}, not a record"
        )
    return schema_id, record


# Field order of the struct returned by the Spark UDF (see decode_udf.DECODED_SCHEMA).
DecodedRow = tuple[
    str,  # status: ok | tombstone | error
    str | None,  # error_class
    str | None,  # error_message
    int | None,  # schema_id (value, else key)
    dict[str, str | None],  # key fields
    str | None,  # op
    int | None,  # lsn
    int | None,  # source ts_ms
    dict[str, str | None],  # after
    dict[str, str | None],  # before
]


def decode_change(
    key: bytes | None, value: bytes | None, provider: StaticSchemaProvider
) -> DecodedRow:
    """Decode a Debezium change event (key and value) into the flat struct Spark expects.

    Never raises: a message that can't be decoded comes back with ``status = 'error'`` and
    the exception class and message, so the job routes it to the dead-letter topic (K01).
    """
    key_fields: dict[str, str | None] = {}
    try:
        if key is not None:
            _, key_rec = decode(key, provider)
            entry = provider.get(parse_header(key)[0])
            key_fields = _flatten(key_rec, _row_types(entry, ".Key"))
        if value is None:
            return (
                "tombstone",
                None,
                None,
                schema_id_of(key),
                key_fields,
                None,
                None,
                None,
                {},
                {},
            )
        schema_id, rec = decode(value, provider)
        entry = provider.get(schema_id)
        row_types = _row_types(entry, ".Value")
        source = rec.get("source") or {}
        lsn = source.get("lsn")
        ts_ms = source.get("ts_ms") if source.get("ts_ms") is not None else rec.get("ts_ms")
        return (
            "ok",
            None,
            None,
            schema_id,
            key_fields,
            str(rec.get("op")) if rec.get("op") is not None else None,
            int(lsn) if lsn is not None else None,
            int(ts_ms) if ts_ms is not None else None,
            _flatten(rec.get("after"), row_types),
            _flatten(rec.get("before"), row_types),
        )
    except Exception as exc:  # K01: undeserialisable
        return (
            "error",
            type(exc).__name__,
            str(exc)[:2000],
            schema_id_of(value) if value is not None else schema_id_of(key),
            key_fields,
            None,
            None,
            None,
            {},
            {},
        )
