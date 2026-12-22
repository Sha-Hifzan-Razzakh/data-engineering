"""Pure DataFrame logic for ``cdc_to_silver``: decode, validate, shape, order, dead-letter.

Nothing here touches Kafka or Delta, so every step is testable on a static DataFrame
with a local Spark session. The streaming entry point (``cdc_to_silver.py``) wires these
functions into ``foreachBatch``.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from typing import Any

from pyspark.sql import Column as SparkColumn
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from streaming.spark import wire
from streaming.spark.config import JOB_NAME, METADATA_COLUMNS, TableSpec

VALID_OPS = ("c", "u", "r", "d")

_STR_MAP = T.MapType(T.StringType(), T.StringType(), valueContainsNull=True)

DECODED_SCHEMA = T.StructType(
    [
        T.StructField("status", T.StringType(), False),
        T.StructField("error_class", T.StringType(), True),
        T.StructField("error_message", T.StringType(), True),
        T.StructField("schema_id", T.IntegerType(), True),
        T.StructField("key", _STR_MAP, True),
        T.StructField("op", T.StringType(), True),
        T.StructField("lsn", T.LongType(), True),
        T.StructField("source_ts_ms", T.LongType(), True),
        T.StructField("after", _STR_MAP, True),
        T.StructField("before", _STR_MAP, True),
    ]
)


def _schema_id_expr(col: str) -> SparkColumn:
    framed = (F.length(F.col(col)) >= wire.HEADER_LEN) & (
        F.hex(F.substring(F.col(col), 1, 1)) == F.lit("00")
    )
    sid = F.conv(F.hex(F.substring(F.col(col), 2, 4)), 16, 10).cast("int")
    return F.when(F.col(col).isNotNull() & framed, sid)


def batch_schema_ids(raw: DataFrame) -> list[int]:
    """Distinct schema ids named by the keys and values of one micro-batch."""
    ids = raw.select(
        F.explode(F.array(_schema_id_expr("key"), _schema_id_expr("value"))).alias("sid")
    )
    return sorted(int(r["sid"]) for r in ids.where("sid IS NOT NULL").distinct().collect())


def make_decode_udf(provider: wire.StaticSchemaProvider) -> Any:
    """Spark UDF decoding ``(key, value)`` with the batch's writer schemas."""

    def _decode(key: bytearray | None, value: bytearray | None) -> wire.DecodedRow:
        return wire.decode_change(
            bytes(key) if key is not None else None,
            bytes(value) if value is not None else None,
            provider,
        )

    return F.udf(_decode, DECODED_SCHEMA)


def decode_batch(raw: DataFrame, provider: wire.StaticSchemaProvider) -> DataFrame:
    """Add the decoded struct ``d`` to a raw Kafka batch (topic, partition, offset, key, value)."""
    return raw.withColumn("d", make_decode_udf(provider)(F.col("key"), F.col("value")))


def _row_col() -> SparkColumn:
    """The row an event describes: ``before`` for deletes, ``after`` otherwise."""
    return F.when(F.col("d.op") == "d", F.col("d.before")).otherwise(F.col("d.after"))


def _cast_field(spec_col: Any, row: SparkColumn) -> SparkColumn:
    raw = row.getItem(spec_col.source)
    if spec_col.blank_to_null:
        raw = F.when(F.trim(raw) == "", F.lit(None)).otherwise(raw)
    return raw.cast(spec_col.spark_type)


def _problems_for(spec: TableSpec) -> SparkColumn:
    """Array of K02 problems for an event of ``spec``'s topic (empty when valid)."""
    row = _row_col()
    checks: list[SparkColumn] = [
        F.when(
            ~F.col("d.op").isin(*VALID_OPS),
            F.concat(F.lit("unsupported op "), F.coalesce(F.col("d.op"), F.lit("null"))),
        ),
        F.when(F.col("d.lsn").isNull(), F.lit("missing source.lsn")),
    ]
    for name in spec.required:
        checks.append(F.when(row.getItem(name).isNull(), F.lit(f"missing {name}")))
    for c in spec.columns:
        if not c.nullable:
            checks.append(
                F.when(
                    row.getItem(c.source).isNotNull() & _cast_field(c, row).isNull(),
                    F.lit(f"{c.source} is not a valid {c.spark_type}"),
                )
            )
    return F.filter(F.array(*checks), lambda x: x.isNotNull())


def classify(decoded: DataFrame, specs: Sequence[TableSpec]) -> DataFrame:
    """Label each decoded event ``valid``, ``tombstone`` or a dead letter (K01/K02).

    Adds ``failed_rule`` and ``failure`` columns; valid rows have both null.
    """
    problems: SparkColumn = F.array().cast("array<string>")
    for spec in specs:
        problems = F.when(F.col("topic") == spec.topic, _problems_for(spec)).otherwise(problems)
    known = F.col("topic").isin(*[s.topic for s in specs])
    status = F.col("d.status")
    return (
        decoded.withColumn("_problems", problems)
        .withColumn(
            "failed_rule",
            F.when(status == "error", F.lit("K01"))
            .when(status == "tombstone", F.lit(None))
            .when(~known, F.lit("K02"))
            .when(F.size("_problems") > 0, F.lit("K02")),
        )
        .withColumn(
            "failure",
            F.when(
                status == "error",
                F.concat_ws(": ", F.col("d.error_class"), F.col("d.error_message")),
            )
            .when(
                ~known & (status == "ok"),
                F.concat(F.lit("no silver_stream table for topic "), F.col("topic")),
            )
            .when(F.col("failed_rule") == "K02", F.concat_ws("; ", F.col("_problems"))),
        )
        .drop("_problems")
    )


def valid_events(classified: DataFrame) -> DataFrame:
    return classified.where((F.col("d.status") == "ok") & F.col("failed_rule").isNull())


def dead_letters(classified: DataFrame) -> DataFrame:
    return classified.where(F.col("failed_rule").isNotNull())


def to_silver(events: DataFrame, spec: TableSpec) -> DataFrame:
    """Typed ``silver_stream`` rows for one table (all events of its topic, unordered)."""
    row = _row_col()
    cols = [_cast_field(c, row).alias(c.name) for c in spec.columns]
    meta = [
        F.col("d.op").alias("_op"),
        F.col("d.lsn").alias("_lsn"),
        F.timestamp_millis(F.col("d.source_ts_ms")).alias("_commit_ts"),
        F.col("topic").alias("_kafka_topic"),
        F.col("partition").cast("int").alias("_kafka_partition"),
        F.col("offset").cast("bigint").alias("_kafka_offset"),
        (F.col("d.op") == "d").alias("_is_deleted"),
        F.current_timestamp().alias("_ingested_at"),
    ]
    return events.where(F.col("topic") == spec.topic).select(*cols, *meta)


def latest_per_key(silver: DataFrame, spec: TableSpec) -> DataFrame:
    """Keep only the newest event per key (rule K03): highest LSN, then highest offset."""
    w = Window.partitionBy(spec.key).orderBy(F.col("_lsn").desc(), F.col("_kafka_offset").desc())
    return silver.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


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


def dlq_records(letters: DataFrame, job_name: str = JOB_NAME) -> DataFrame:
    """Shape dead letters as the ``e1bank.dlq`` record (P4 columns tab): key + JSON value.

    ``dlq_id`` is derived from job, topic, partition and offset, so a retried micro-batch
    writes the same id twice instead of two different records.
    """
    error_class = F.when(
        F.col("failed_rule") == "K01", F.coalesce(F.col("d.error_class"), F.lit("DecodeError"))
    ).otherwise(F.lit("ValidationError"))
    payload = F.struct(
        _dlq_id().alias("dlq_id"),
        F.lit(job_name).alias("job_name"),
        F.col("failed_rule").alias("failed_rule"),
        error_class.alias("error_class"),
        F.substring(F.coalesce(F.col("failure"), F.lit("")), 1, 2000).alias("error_message"),
        F.col("topic").alias("source_topic"),
        F.col("partition").cast("int").alias("source_partition"),
        F.col("offset").cast("bigint").alias("source_offset"),
        F.base64(F.col("key")).alias("source_key"),
        F.base64(F.col("value")).alias("source_value"),
        F.col("d.schema_id").alias("schema_id"),
        F.date_format(F.current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").alias("failed_at"),
    )
    return letters.select(
        _dlq_id().cast("binary").alias("key"),
        F.to_json(payload, {"ignoreNullFields": "false"}).alias("value"),  # keep null schema_id
    )


def silver_ddl(spec: TableSpec, ident: str, location: str | None = None) -> str:
    """``CREATE TABLE IF NOT EXISTS`` for a ``silver_stream`` Delta table."""
    cols = [f"`{c.name}` {c.spark_type}{'' if c.nullable else ' NOT NULL'}" for c in spec.columns]
    cols += [f"`{n}` {t}{'' if null else ' NOT NULL'}" for n, t, null in METADATA_COLUMNS]
    where = f" LOCATION '{location}'" if location else ""
    return f"CREATE TABLE IF NOT EXISTS {ident} ({', '.join(cols)}) USING DELTA{where}"


def count_by(df: DataFrame, column: str) -> dict[str, int]:
    """Row counts per value of ``column`` (nested fields such as ``d.status`` allowed)."""
    grouped = df.groupBy(F.col(column).alias("_v")).agg(F.count("*").alias("n"))
    return {str(r["_v"]): int(r["n"]) for r in grouped.collect()}


def topics_of(specs: Iterable[TableSpec]) -> list[str]:
    return [s.topic for s in specs]
