"""Spark Structured Streaming job: Debezium change topics → Delta ``silver_stream`` tables.

P4 tab, stream ``cdc_to_silver`` (ADR-026, ADR-028, ADR-031; rules K01 to K03).

Each micro-batch (``foreachBatch``):

1. reads the schema ids the batch actually contains and fetches those writer schemas
   from the registry once, on the driver (``wire.fetch_schemas``);
2. decodes every message with its own writer schema; undecodable bytes are K01 dead letters;
3. validates required fields, op and LSN (K02); invalid events are dead letters too;
4. writes all dead letters to ``e1bank.dlq`` (idempotent producer, stable ``dlq_id``);
5. keeps the newest event per key (highest LSN, then highest offset) and MERGEs it into
   ``silver_stream.<table>``. The MERGE updates a row only when the incoming ``_lsn`` is
   higher than the stored one, so an older event never overwrites a newer one and
   replaying any range of offsets changes nothing (K03, exactly-once *effect*).

Deletes (``op = d``) are soft: the row keeps its ``before`` values with ``_is_deleted =
true`` (ADR-031). Debezium's tombstone that follows each delete only exists for Kafka log
compaction and is ignored.

Checkpoints live under ``<root>/cdc_to_silver/<version>``. Bumping the version (or
``E1_CHECKPOINT_VERSION``) replays every topic from ``startingOffsets``; that is safe
because the MERGE is idempotent. See ``streaming/spark/README.md`` for recovery steps.

    python -m streaming.spark.cdc_to_silver --available-now
"""

from __future__ import annotations

import argparse
import json
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass, field

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQuery

from streaming.spark import transform, wire
from streaming.spark.config import JOB_NAME, JobSettings, TableSpec

log = logging.getLogger("streaming.spark.cdc_to_silver")

Fetch = Callable[[int], str | None]
DlqWriter = Callable[[DataFrame, JobSettings], int]
Merger = Callable[[DataFrame, TableSpec, JobSettings, int], None]


def build_session(app_name: str = JOB_NAME, shuffle_partitions: int = 4) -> SparkSession:
    """Spark session with Delta Lake and the Kafka source/sink on the classpath.

    The Kafka connector version must match Spark's, so it is derived from ``pyspark``.
    Jars are resolved from Maven by ``spark.jars.packages`` on first start.
    """
    import pyspark
    from delta import configure_spark_with_delta_pip

    kafka_pkg = f"org.apache.spark:spark-sql-kafka-0-10_2.12:{pyspark.__version__}"
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")
    )
    return configure_spark_with_delta_pip(builder, extra_packages=[kafka_pkg]).getOrCreate()


def ensure_tables(spark: SparkSession, settings: JobSettings) -> None:
    """Create the ``silver_stream`` schema and one Delta table per topic if missing."""
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {settings.schema}")
    for spec in settings.tables:
        location = settings.table_location(spec)
        spark.sql(transform.silver_ddl(spec, settings.table_ident(spec), location))


def merge_sql(spec: TableSpec, target: str, source_view: str) -> str:
    """MERGE that applies an event only when it is newer than the stored row (K03)."""
    return (
        f"MERGE INTO {target} AS t USING {source_view} AS s "
        f"ON t.`{spec.key}` = s.`{spec.key}` "
        "WHEN MATCHED AND s._lsn > t._lsn THEN UPDATE SET * "
        "WHEN NOT MATCHED THEN INSERT *"
    )


def merge_delta(latest: DataFrame, spec: TableSpec, settings: JobSettings, batch_id: int) -> None:
    """MERGE one batch's newest-per-key rows into the Delta table."""
    spark = latest.sparkSession
    view = f"_cdc_{spec.table}_{batch_id}"
    latest.createOrReplaceTempView(view)
    try:
        spark.sql(merge_sql(spec, settings.table_ident(spec), view))
    finally:
        spark.catalog.dropTempView(view)


def write_dlq_kafka(letters: DataFrame, settings: JobSettings) -> int:
    """Write dead letters to ``e1bank.dlq`` with an idempotent producer; returns the count."""
    records = transform.dlq_records(letters).persist()
    try:
        count = records.count()
        if count:
            (
                records.write.format("kafka")
                .option("kafka.bootstrap.servers", settings.bootstrap)
                .option("kafka.enable.idempotence", "true")
                .option("kafka.acks", "all")
                .option("topic", settings.dlq_topic)
                .save()
            )
        return count
    finally:
        records.unpersist()


@dataclass
class BatchResult:
    """What one micro-batch did; logged as JSON and kept for tests and the e2e check."""

    batch_id: int
    read: int = 0
    dead_letters: int = 0
    tombstones: int = 0
    merged: dict[str, int] = field(default_factory=dict)  # table -> rows offered to MERGE
    seconds: float = 0.0

    def as_json(self) -> str:
        return json.dumps({"job": JOB_NAME, **self.__dict__}, sort_keys=True)


def process_batch(
    batch: DataFrame,
    batch_id: int,
    settings: JobSettings,
    fetch: Fetch,
    dlq_writer: DlqWriter = write_dlq_kafka,
    merger: Merger = merge_delta,
) -> BatchResult:
    """The ``foreachBatch`` body. Safe to re-run for the same batch (retries, replays).

    Dead letters are written before the MERGE: if the MERGE fails Spark retries the whole
    batch and re-sends the same records with the same ``dlq_id``, so consumers can dedupe.
    """
    started = time.monotonic()
    result = BatchResult(batch_id=batch_id)
    provider = wire.fetch_schemas(transform.batch_schema_ids(batch), fetch)
    classified = transform.classify(
        transform.decode_batch(batch, provider), settings.tables
    ).persist()
    try:
        result.read = classified.count()
        if result.read == 0:
            return result
        statuses = transform.count_by(classified, "d.status")
        result.tombstones = statuses.get("tombstone", 0)
        result.dead_letters = dlq_writer(transform.dead_letters(classified), settings)
        events = transform.valid_events(classified)
        for spec in settings.tables:
            latest = transform.latest_per_key(transform.to_silver(events, spec), spec).persist()
            try:
                offered = latest.count()
                if offered:
                    merger(latest, spec, settings, batch_id)
                result.merged[spec.table] = offered
            finally:
                latest.unpersist()
        return result
    finally:
        classified.unpersist()
        result.seconds = round(time.monotonic() - started, 3)
        log.info(result.as_json())


def read_changes(spark: SparkSession, settings: JobSettings) -> DataFrame:
    """Kafka source over every change topic, with back-pressure (``maxOffsetsPerTrigger``)."""
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.bootstrap)
        .option("subscribe", ",".join(transform.topics_of(settings.tables)))
        .option("startingOffsets", settings.starting_offsets)
        .option("maxOffsetsPerTrigger", str(settings.max_offsets_per_trigger))
        .option("failOnDataLoss", str(settings.fail_on_data_loss).lower())
        .load()
        .select("topic", "partition", "offset", "key", "value")
    )


def start(
    spark: SparkSession,
    settings: JobSettings,
    *,
    available_now: bool = True,
    processing_time: str = "10 seconds",
    fetch: Fetch | None = None,
) -> StreamingQuery:
    """Create the tables if needed and start the streaming query."""
    ensure_tables(spark, settings)
    fetcher = fetch or wire.registry_fetcher(settings.registry_url)

    def _each(batch: DataFrame, batch_id: int) -> None:
        process_batch(batch, batch_id, settings, fetcher)

    writer = (
        read_changes(spark, settings)
        .writeStream.queryName(JOB_NAME)
        .option("checkpointLocation", settings.checkpoint_dir)
        .foreachBatch(_each)
    )
    writer = (
        writer.trigger(availableNow=True)
        if available_now
        else writer.trigger(processingTime=processing_time)
    )
    return writer.start()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--available-now", action="store_true", help="drain the topics, then stop")
    parser.add_argument(
        "--processing-time", default="10 seconds", help="trigger when running continuously"
    )
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    settings = JobSettings.from_env()
    spark = build_session()
    query = start(
        spark, settings, available_now=args.available_now, processing_time=args.processing_time
    )
    query.awaitTermination()
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())


__all__: list[str] = [
    "BatchResult",
    "build_session",
    "ensure_tables",
    "merge_delta",
    "merge_sql",
    "process_batch",
    "read_changes",
    "start",
    "write_dlq_kafka",
]
