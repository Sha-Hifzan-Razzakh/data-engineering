"""Parse ``e1bank.events.account`` messages (outbox events) in a micro-batch.

PR-26 publishes outbox events as plain JSON (the expanded ``payload``), keyed by account
id, with the event id, type and version in Kafka headers (``id``, ``eventType``,
``eventVersion``); the Avro contracts live in the registry and in ``streaming/schemas``.
This module turns a raw Kafka batch into typed event rows and dead letters:

* K01: the value is not JSON, or the ``eventType`` header is missing or unknown;
* K02: a field the event's contract requires is missing or has a bad value (an amount that
  is not a decimal, a date that is not ISO).

The required fields per event type are read from the ``.avsc`` contracts, so the contract
and the check never drift apart.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from pyspark.sql import Column as SparkColumn
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from streaming.spark.alert_config import EVENT_TYPES, JOB_NAME

SCHEMAS_DIR = Path(__file__).resolve().parents[1] / "schemas"

# Every payload field of the three contracts, typed as JSON carries it.
PAYLOAD_SCHEMA = T.StructType(
    [
        T.StructField("account_id", T.LongType()),
        T.StructField("district_id", T.IntegerType()),
        T.StructField("owner_client_id", T.LongType()),
        T.StructField("opened_date", T.StringType()),
        T.StructField("trans_id", T.LongType()),
        T.StructField("trans_date", T.StringType()),
        T.StructField("type", T.StringType()),
        T.StructField("k_symbol", T.StringType()),
        T.StructField("amount", T.StringType()),
        T.StructField("balance_after", T.StringType()),
        T.StructField("loan_id", T.LongType()),
        T.StructField("old_status", T.StringType()),
        T.StructField("new_status", T.StringType()),
        T.StructField("replay_date", T.StringType()),
    ]
)

DECIMAL_FIELDS = ("amount", "balance_after")
DATE_FIELDS = ("opened_date", "trans_date", "replay_date")


def required_fields(schemas_dir: Path = SCHEMAS_DIR) -> dict[str, tuple[str, ...]]:
    """Fields each event type must carry: every non-nullable field of its ``.avsc``."""
    out: dict[str, tuple[str, ...]] = {}
    for event_type in EVENT_TYPES:
        contract = json.loads((schemas_dir / f"{event_type}.avsc").read_text(encoding="utf-8"))
        names = []
        for f in contract["fields"]:
            ftype = f["type"]
            nullable = isinstance(ftype, list) and "null" in ftype
            if not nullable:
                names.append(f["name"])
        out[event_type] = tuple(names)
    return out


def _header(name: str) -> SparkColumn:
    """Value of one Kafka header as a string (null when absent)."""
    matched = F.filter(F.col("headers"), lambda h: h["key"] == F.lit(name))
    return F.when(F.size(matched) > 0, F.element_at(matched, 1)["value"].cast("string"))


def _missing_or_bad(event_type: str, fields: tuple[str, ...]) -> SparkColumn:
    """Comma-separated list of problems for one event type, empty string when valid."""
    checks: list[SparkColumn] = []
    for name in fields:
        raw = F.col(f"p.{name}")
        problem = raw.isNull()
        if name in DECIMAL_FIELDS:
            problem = problem | raw.cast("decimal(14,2)").isNull()
        if name in DATE_FIELDS:
            problem = problem | F.to_date(raw, "yyyy-MM-dd").isNull()
        checks.append(F.when(problem, F.lit(name)))
    joined = F.concat_ws(",", *checks)
    return F.when(F.col("event_type") == event_type, joined)


def parse(raw: DataFrame, required: Mapping[str, tuple[str, ...]] | None = None) -> DataFrame:
    """Decode a Kafka batch (topic, partition, offset, timestamp, key, value, headers).

    Returns one row per message with ``status`` ``ok`` or ``dead`` plus ``failed_rule`` and
    ``failure`` for dead letters. Typed columns are filled for valid rows.
    """
    req = dict(required or required_fields())
    text = F.col("value").cast("string")
    with_payload = raw.select(
        "topic",
        "partition",
        "offset",
        "key",
        "value",
        F.col("timestamp").alias("kafka_ts"),
        _header("id").alias("event_id"),
        _header("eventType").alias("event_type"),
        F.coalesce(_header("eventVersion").cast("int"), F.lit(1)).alias("event_version"),
        F.from_json(text, PAYLOAD_SCHEMA, {"mode": "PERMISSIVE"}).alias("p"),
        # from_json returns a struct of nulls for non-JSON input; detect that separately.
        F.when(text.isNull() | F.get_json_object(text, "$").isNull(), F.lit(True))
        .otherwise(F.lit(False))
        .alias("_not_json"),
    )
    problems = F.coalesce(*[_missing_or_bad(t, req[t]) for t in EVENT_TYPES], F.lit(""))
    k01 = (
        F.col("_not_json")
        | F.col("event_type").isNull()
        | ~F.col("event_type").isin(*EVENT_TYPES)
        | F.col("event_id").isNull()
    )
    k01_reason = (
        F.when(F.col("_not_json"), F.lit("value is not a JSON object"))
        .when(F.col("event_type").isNull(), F.lit("missing eventType header"))
        .when(
            ~F.col("event_type").isin(*EVENT_TYPES),
            F.concat(F.lit("unknown eventType "), F.col("event_type")),
        )
        .otherwise(F.lit("missing id header"))
    )
    classified = with_payload.withColumn("_problems", F.when(k01, F.lit(None)).otherwise(problems))
    classified = classified.select(
        "*",
        F.when(k01, F.lit("dead"))
        .when(F.col("_problems") != "", F.lit("dead"))
        .otherwise(F.lit("ok"))
        .alias("status"),
        F.when(k01, F.lit("K01")).when(F.col("_problems") != "", F.lit("K02")).alias("failed_rule"),
        F.when(k01, k01_reason)
        .when(
            F.col("_problems") != "",
            F.concat(F.lit("missing or invalid: "), F.col("_problems")),
        )
        .alias("failure"),
    )
    return classified.select(
        "topic",
        "partition",
        "offset",
        "key",
        "value",
        "kafka_ts",
        "event_id",
        "event_type",
        "event_version",
        "status",
        "failed_rule",
        "failure",
        F.col("p.account_id").alias("account_id"),
        F.col("p.district_id").alias("district_id"),
        F.col("p.owner_client_id").alias("owner_client_id"),
        F.to_date(F.col("p.opened_date"), "yyyy-MM-dd").alias("opened_date"),
        F.col("p.trans_id").alias("trans_id"),
        F.to_date(F.col("p.trans_date"), "yyyy-MM-dd").alias("trans_date"),
        F.col("p.type").alias("type_code"),
        F.col("p.k_symbol").alias("k_symbol_code"),
        F.col("p.amount").cast("decimal(12,2)").alias("amount_czk"),
        F.col("p.balance_after").cast("decimal(12,2)").alias("balance_czk"),
        F.col("p.loan_id").alias("loan_id"),
        F.col("p.old_status").alias("old_status"),
        F.col("p.new_status").alias("new_status"),
    )


def valid(parsed: DataFrame) -> DataFrame:
    return parsed.where(F.col("status") == "ok")


def dead(parsed: DataFrame) -> DataFrame:
    return parsed.where(F.col("status") == "dead")


def _dlq_id() -> SparkColumn:
    h = F.md5(
        F.concat_ws(
            "|",
            F.lit(JOB_NAME),
            F.col("topic"),
            F.col("partition").cast("string"),
            F.col("offset").cast("string"),
        )
    )
    parts = [F.substring(h, s, n) for s, n in ((1, 8), (9, 4), (13, 4), (17, 4), (21, 12))]
    return F.concat_ws("-", *parts)


def dlq_records(letters: DataFrame) -> DataFrame:
    """Dead letters shaped as the ``e1bank.dlq`` record (same layout as ``cdc_to_silver``)."""
    error_class = F.when(F.col("failed_rule") == "K01", F.lit("DecodeError")).otherwise(
        F.lit("ValidationError")
    )
    payload = F.struct(
        _dlq_id().alias("dlq_id"),
        F.lit(JOB_NAME).alias("job_name"),
        F.col("failed_rule").alias("failed_rule"),
        error_class.alias("error_class"),
        F.substring(F.coalesce(F.col("failure"), F.lit("")), 1, 2000).alias("error_message"),
        F.col("topic").alias("source_topic"),
        F.col("partition").cast("int").alias("source_partition"),
        F.col("offset").cast("bigint").alias("source_offset"),
        F.base64(F.col("key")).alias("source_key"),
        F.base64(F.col("value")).alias("source_value"),
        F.lit(None).cast("int").alias("schema_id"),
        F.date_format(F.current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").alias("failed_at"),
    )
    return letters.select(
        _dlq_id().cast("binary").alias("key"),
        F.to_json(payload, {"ignoreNullFields": "false"}).alias("value"),
    )


def as_dicts(df: DataFrame) -> list[dict[str, Any]]:
    """Collect a small DataFrame to the driver as plain dicts.

    Timestamps travel as epoch microseconds and come back as UTC-aware datetimes, so the
    result never depends on the driver's local time zone (PySpark's ``collect`` would
    return naive local times).
    """
    ts_cols = {f.name for f in df.schema.fields if isinstance(f.dataType, T.TimestampType)}
    projected = df.select(
        *[F.unix_micros(F.col(c)).alias(c) if c in ts_cols else F.col(c) for c in df.columns]
    )
    out: list[dict[str, Any]] = []
    for row in projected.collect():
        item = row.asDict()
        for c in ts_cols:
            if item[c] is not None:
                item[c] = _EPOCH + timedelta(microseconds=int(item[c]))
        out.append(item)
    return out


_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


__all__ = [
    "PAYLOAD_SCHEMA",
    "as_dicts",
    "dead",
    "dlq_records",
    "parse",
    "required_fields",
    "valid",
]
