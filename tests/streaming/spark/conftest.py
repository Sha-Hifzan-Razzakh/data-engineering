"""Fixtures for the cdc_to_silver tests: Debezium-shaped Avro schemas and a local Spark.

The schemas mirror what the Avro converter registers for ``src.transaction`` with
``decimal.handling.mode=precise`` and ``time.precision.mode=adaptive`` (P4 columns tab).
"""

from __future__ import annotations

import io
import json
import shutil
from collections.abc import Callable, Iterator
from typing import Any

import pytest

NS = "e1bank.src.transaction"
DECIMAL = {
    "type": "bytes",
    "scale": 2,
    "precision": 12,
    "connect.version": 1,
    "connect.parameters": {"scale": "2", "connect.decimal.precision": "12"},
    "connect.name": "org.apache.kafka.connect.data.Decimal",
    "logicalType": "decimal",
}
NULL_STR: list[Any] = ["null", "string"]

KEY_SCHEMA = {
    "type": "record",
    "name": "Key",
    "namespace": NS,
    "fields": [{"name": "trans_id", "type": "int"}],
    "connect.name": f"{NS}.Key",
}

VALUE_RECORD = {
    "type": "record",
    "name": "Value",
    "fields": [
        {"name": "trans_id", "type": "int"},
        {"name": "account_id", "type": "int"},
        {
            "name": "trans_date",
            "type": {"type": "int", "connect.version": 1, "connect.name": "io.debezium.time.Date"},
        },
        {"name": "type", "type": "string"},
        {"name": "operation", "type": NULL_STR, "default": None},
        {"name": "amount", "type": DECIMAL},
        {"name": "balance", "type": DECIMAL},
        {"name": "k_symbol", "type": NULL_STR, "default": None},
        {"name": "bank", "type": NULL_STR, "default": None},
        {"name": "account", "type": NULL_STR, "default": None},
    ],
    "connect.name": f"{NS}.Value",
}

SOURCE_RECORD = {
    "type": "record",
    "name": "Source",
    "namespace": "io.debezium.connector.postgresql",
    "fields": [
        {"name": "version", "type": "string"},
        {"name": "connector", "type": "string"},
        {"name": "ts_ms", "type": "long"},
        {"name": "db", "type": "string"},
        {"name": "schema", "type": "string"},
        {"name": "table", "type": "string"},
        {"name": "lsn", "type": ["null", "long"], "default": None},
    ],
}

ENVELOPE_SCHEMA = {
    "type": "record",
    "name": "Envelope",
    "namespace": NS,
    "fields": [
        {"name": "before", "type": ["null", VALUE_RECORD], "default": None},
        {"name": "after", "type": ["null", "Value"], "default": None},
        {"name": "source", "type": SOURCE_RECORD},
        {"name": "op", "type": "string"},
        {"name": "ts_ms", "type": ["null", "long"], "default": None},
    ],
    "connect.name": f"{NS}.Envelope",
}

KEY_ID, VALUE_ID = 11, 12
SCHEMAS = {KEY_ID: json.dumps(KEY_SCHEMA), VALUE_ID: json.dumps(ENVELOPE_SCHEMA)}


def row(
    trans_id: int, amount: str = "100.00", balance: str = "1000.00", **over: Any
) -> dict[str, Any]:
    from decimal import Decimal

    base: dict[str, Any] = {
        "trans_id": trans_id,
        "account_id": 7,
        "trans_date": 18628,  # 2021-01-01
        "type": "PRIJEM",
        "operation": "VKLAD",
        "amount": Decimal(amount),
        "balance": Decimal(balance),
        "k_symbol": None,
        "bank": "",
        "account": None,
    }
    base.update(over)
    return base


@pytest.fixture(scope="session")
def avro() -> Any:
    return pytest.importorskip("fastavro")


@pytest.fixture(scope="session")
def encode(avro: Any) -> Callable[..., tuple[bytes, bytes | None]]:
    """Build a framed (key, value) Debezium change message."""
    from streaming.spark import wire

    key_parsed = avro.parse_schema(KEY_SCHEMA)
    value_parsed = avro.parse_schema(ENVELOPE_SCHEMA)

    def _write(schema: Any, record: dict[str, Any]) -> bytes:
        buf = io.BytesIO()
        avro.schemaless_writer(buf, schema, record)
        return buf.getvalue()

    def _encode(
        trans_id: int,
        op: str | None,
        lsn: int | None,
        after: dict[str, Any] | None = None,
        before: dict[str, Any] | None = None,
    ) -> tuple[bytes, bytes | None]:
        key = wire.frame(KEY_ID, _write(key_parsed, {"trans_id": trans_id}))
        if op is None:  # tombstone
            return key, None
        source = {
            "version": "3.2.0.Final",
            "connector": "postgresql",
            "ts_ms": 1_700_000_000_000 + (lsn or 0),
            "db": "e1bank",
            "schema": "src",
            "table": "transaction",
            "lsn": lsn,
        }
        envelope = {"before": before, "after": after, "source": source, "op": op, "ts_ms": None}
        return key, wire.frame(VALUE_ID, _write(value_parsed, envelope))

    return _encode


@pytest.fixture(scope="session")
def provider(avro: Any) -> Any:
    from streaming.spark import wire

    return wire.StaticSchemaProvider(raw=dict(SCHEMAS))


@pytest.fixture(scope="session")
def spark() -> Iterator[Any]:
    pytest.importorskip("pyspark")
    if shutil.which("java") is None:
        pytest.skip("java not available for a local Spark session")
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[2]")
        .appName("e1-cdc-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture
def raw_batch(
    spark: Any,
) -> Callable[[list[tuple[str, int, int, bytes | None, bytes | None]]], Any]:
    """A static DataFrame shaped like the Kafka source: topic, partition, offset, key, value."""
    from pyspark.sql import types as T

    schema = T.StructType(
        [
            T.StructField("topic", T.StringType()),
            T.StructField("partition", T.IntegerType()),
            T.StructField("offset", T.LongType()),
            T.StructField("key", T.BinaryType()),
            T.StructField("value", T.BinaryType()),
        ]
    )

    def _make(rows: list[tuple[str, int, int, bytes | None, bytes | None]]) -> Any:
        return spark.createDataFrame(
            [
                (t, p, o, bytearray(k) if k else None, bytearray(v) if v else None)
                for t, p, o, k, v in rows
            ],
            schema,
        )

    return _make
