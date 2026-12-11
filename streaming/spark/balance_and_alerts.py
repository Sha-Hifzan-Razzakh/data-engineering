"""Spark Structured Streaming job: outbox events → live balances, alerts and RabbitMQ.

P4 tab, stream ``balance_and_alerts`` (ADR-026, ADR-029, ADR-030; rule A01; production
features: inferred ``account_ref`` with a 24-hour warning, 60-minute alert dedup window).

Each micro-batch (``foreachBatch``) on ``e1bank.events.account``:

1. parses the JSON events by their ``eventType`` header; bad messages (K01, K02) go to
   ``e1bank.dlq`` with their source offset and the batch carries on;
2. in ONE Postgres transaction:
   * AccountOpened upserts ``gold.account_ref``; an event for an account that has no
     row yet creates an inferred row, which the AccountOpened later completes in place;
   * the newest TransactionPosted per account upserts ``gold.account_balance_live``
     (an older event never overwrites a newer one);
   * rules from ``streaming/alerts.yaml`` fire; each hit lands in ``gold.alert`` keyed by
     SHA-256(rule, account, window start), and each event counts once (``alert_event``),
     so repeats in the window raise ``occurrences`` instead of making new alerts;
   * commit-to-sink latency goes to ``gold.stream_latency`` (kept 7 days);
3. after the commit, every ``pending`` alert is published to the ``alerts`` exchange with
   publisher confirms; confirmed alerts become ``sent``.

Every Postgres write is idempotent, so a retried batch or an offset reset changes nothing
and sends nothing twice (exactly-once effect; RabbitMQ delivery is at-least-once with the
``alert_id`` as message id for consumer dedup).

    python -m streaming.spark.balance_and_alerts --available-now
"""

from __future__ import annotations

import argparse
import json
import logging
import time
from collections.abc import Callable
from contextlib import AbstractContextManager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import psycopg
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQuery

from streaming.spark import alert_eval, events, pg_sink, rabbit
from streaming.spark.alert_config import JOB_NAME, AlertConfig, JobSettings, load_config

log = logging.getLogger("streaming.spark.balance_and_alerts")

Connect = Callable[[str], AbstractContextManager[psycopg.Connection[Any]]]
ChannelFactory = Callable[[str], AbstractContextManager[Any]]
DlqWriter = Callable[[DataFrame, JobSettings], int]


def _connect(dsn: str) -> AbstractContextManager[psycopg.Connection[Any]]:
    return psycopg.connect(dsn)


def build_session(app_name: str = JOB_NAME, shuffle_partitions: int = 4) -> SparkSession:
    """Spark session with the Kafka source/sink (version derived from ``pyspark``)."""
    import pyspark

    kafka_pkg = f"org.apache.spark:spark-sql-kafka-0-10_2.12:{pyspark.__version__}"
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.jars.packages", kafka_pkg)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def write_dlq_kafka(letters: DataFrame, settings: JobSettings) -> int:
    """Write dead letters to ``e1bank.dlq`` with an idempotent producer; returns the count."""
    records = events.dlq_records(letters).persist()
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
    """What one micro-batch did; logged as one JSON line."""

    batch_id: int
    read: int = 0
    dead_letters: int = 0
    events: int = 0
    rate_source: str = ""
    accounts_opened: int = 0
    inferred: list[int] = field(default_factory=list)
    balances: int = 0
    hits: int = 0
    new_alerts: int = 0
    alert_events_added: int = 0
    published: int = 0
    unresolved_inferred: int = 0
    seconds: float = 0.0

    def as_json(self) -> str:
        return json.dumps({"job": JOB_NAME, **self.__dict__}, sort_keys=True, default=str)


def apply_batch(
    conn: psycopg.Connection[Any],
    valid: DataFrame,
    config: AlertConfig,
    settings: JobSettings,
    result: BatchResult,
    now: datetime | None = None,
) -> None:
    """All Postgres writes for one batch (the caller owns the transaction)."""
    rate, result.rate_source = pg_sink.czk_to_aed(conn, config.czk_to_aed_fallback)

    opened = events.as_dicts(alert_eval.accounts_opened(valid))
    seen = [int(r["account_id"]) for r in events.as_dicts(alert_eval.accounts_seen(valid))]
    result.accounts_opened = pg_sink.upsert_account_refs(conn, opened)
    result.inferred = pg_sink.infer_missing_refs(conn, seen, now)

    result.balances = pg_sink.upsert_balances(
        conn, events.as_dicts(alert_eval.latest_balances(valid, rate))
    )

    hits: list[pg_sink.Hit] = []
    stateless = alert_eval.stateless_hits(valid, config, rate)
    if stateless is not None:
        hits += [pg_sink.Hit.from_row(r) for r in events.as_dicts(stateless)]
    if burst := config.enabled("DEBIT_BURST"):
        days = pg_sink.record_debits(conn, events.as_dicts(alert_eval.debits(valid, rate)))
        hits += pg_sink.burst_hits(conn, burst, days)
    result.hits = len(hits)
    recorded = pg_sink.record_hits(conn, hits, config)
    result.new_alerts = len(recorded.new_alert_ids)
    result.alert_events_added = recorded.new_events

    pg_sink.record_latency(
        conn,
        events.as_dicts(alert_eval.latency(valid)),
        sink_ts=now,
        retention_days=settings.latency_retention_days,
    )


def publish_pending(
    settings: JobSettings,
    config: AlertConfig,
    connect: Connect = _connect,
    channel_factory: ChannelFactory = rabbit.open_channel,
) -> int:
    """Send every pending alert and mark the confirmed ones ``sent``."""
    with connect(settings.dsn) as conn:
        pending = pg_sink.pending_alerts(conn)
    if not pending:
        return 0
    with channel_factory(settings.rabbitmq_url) as channel:
        confirmed = rabbit.publish(pending, channel, config)
    with connect(settings.dsn) as conn:
        pg_sink.mark_sent(conn, confirmed)
    return len(confirmed)


def process_batch(
    batch: DataFrame,
    batch_id: int,
    settings: JobSettings,
    config: AlertConfig,
    *,
    dlq_writer: DlqWriter = write_dlq_kafka,
    connect: Connect = _connect,
    channel_factory: ChannelFactory = rabbit.open_channel,
    now: datetime | None = None,
) -> BatchResult:
    """The ``foreachBatch`` body. Safe to re-run for the same batch (retries, replays)."""
    started = time.monotonic()
    result = BatchResult(batch_id=batch_id)
    parsed = events.parse(batch).persist()
    try:
        result.read = parsed.count()
        if result.read == 0:
            return result
        result.dead_letters = dlq_writer(events.dead(parsed), settings)
        valid = events.valid(parsed).persist()
        try:
            result.events = valid.count()
            if result.events:
                with connect(settings.dsn) as conn:
                    apply_batch(conn, valid, config, settings, result, now)
        finally:
            valid.unpersist()
        with connect(settings.dsn) as conn:
            result.unresolved_inferred = len(
                pg_sink.unresolved_inferred(conn, config.unresolved_warn_hours, now)
            )
        if result.unresolved_inferred:
            log.warning(
                "%d inferred accounts have no AccountOpened after %dh",
                result.unresolved_inferred,
                config.unresolved_warn_hours,
            )
        if settings.publish:
            result.published = publish_pending(settings, config, connect, channel_factory)
        return result
    finally:
        parsed.unpersist()
        result.seconds = round(time.monotonic() - started, 3)
        log.info(result.as_json())


def read_events(spark: SparkSession, settings: JobSettings) -> DataFrame:
    """Kafka source over the events topic, headers included, with back-pressure."""
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.bootstrap)
        .option("subscribe", settings.events_topic)
        .option("includeHeaders", "true")
        .option("startingOffsets", settings.starting_offsets)
        .option("maxOffsetsPerTrigger", str(settings.max_offsets_per_trigger))
        .option("failOnDataLoss", str(settings.fail_on_data_loss).lower())
        .load()
        .select("topic", "partition", "offset", "timestamp", "key", "value", "headers")
    )


def ensure_tables(settings: JobSettings, connect: Connect = _connect) -> None:
    with connect(settings.dsn) as conn:
        pg_sink.ensure_tables(conn)


def start(
    spark: SparkSession,
    settings: JobSettings,
    config: AlertConfig,
    *,
    available_now: bool = True,
    processing_time: str = "5 seconds",
) -> StreamingQuery:
    """Create the sink tables if needed and start the streaming query."""
    ensure_tables(settings)

    def _each(batch: DataFrame, batch_id: int) -> None:
        process_batch(batch, batch_id, settings, config, now=datetime.now(UTC))

    writer = (
        read_events(spark, settings)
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
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--available-now", action="store_true", help="drain the topic, then stop")
    parser.add_argument("--processing-time", default="5 seconds", help="continuous trigger")
    parser.add_argument("--alerts-config", default=None, help="alerts.yaml path")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    settings = JobSettings.from_env()
    config = load_config(args.alerts_config)
    spark = build_session()
    query = start(
        spark,
        settings,
        config,
        available_now=args.available_now,
        processing_time=args.processing_time,
    )
    query.awaitTermination()
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())


__all__ = [
    "BatchResult",
    "apply_batch",
    "build_session",
    "ensure_tables",
    "process_batch",
    "publish_pending",
    "read_events",
    "start",
    "write_dlq_kafka",
]
