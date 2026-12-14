"""Spark Structured Streaming job: Coinbase trades to 1-minute price bars with a watermark.

P4 tab, stream ``price_minute`` (window tumbling 1 minute, watermark 2 minutes, late sink;
requirements: late events, restart; P4 columns tab: ``gold.price_minute_live``,
``gold.late_price_event``, ``gold.stream_latency``, ``ctl.stream_reconciliation``).

Design decision (documented in the PR): the watermark is kept explicitly, in Postgres
(``ctl.stream_watermark``), instead of with Spark's ``withWatermark``. Spark's stateful
operators silently drop rows older than the watermark, and this stream must *capture* them
in ``gold.late_price_event``. The semantics are Spark's own: the watermark is the maximum
event time seen so far minus the allowed lateness (2 minutes), it is read at the start of a
micro-batch and advanced after it, and a window becomes final once the watermark passes its
end. Keeping it in Postgres also means a restart or an offset reset judges late trades
against the same watermark.

Each micro-batch (``foreachBatch``) on ``market.coinbase.trades``:

1. decodes the Confluent-framed Avro records with the writer schemas the batch actually
   names (fetched once on the driver); undecodable messages (K01), missing fields (K02) and
   non-positive price or size (K04) go to ``e1bank.dlq`` with their source offset;
2. splits valid trades against the watermark at batch start: older trades are *late*;
3. in ONE Postgres transaction:
   * new on-time trades land in ``gold.price_trade_seen`` (dedup on ``product_id`` +
     ``trade_id``: Coinbase repeats recent trades in the snapshot after every reconnect);
   * every minute those trades touch is rebuilt from ``price_trade_seen``: open and close by
     ``trade_ts`` (then ``trade_id``), high, low, volume, VWAP, trade count, close in AED at
     the 3.6725 USD peg; a rebuild that changes nothing doesn't touch the row;
   * late trades not seen before land in ``gold.late_price_event`` and are never counted;
   * the watermark advances; bars whose window ended before it become ``is_final``;
   * commit-to-sink latency (producer receive time → sink) goes to ``gold.stream_latency``;
   * one ``ctl.stream_reconciliation`` row per topic partition: messages in = applied +
     late + duplicate + dead letters, or ``balanced`` is false.

Every write is idempotent, so a retried batch or an offset reset changes no bar.

    python -m streaming.spark.price_minute --available-now
    python -m streaming.spark.price_minute --processing-time "2 seconds" --timeout-s 120
"""

from __future__ import annotations

import argparse
import io
import json
import logging
import os
import time
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from contextlib import AbstractContextManager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import psycopg
from pyspark.sql import Column as SparkColumn
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.streaming import StreamingQuery

from streaming.ops.ddl import ensure_tables
from streaming.spark import wire
from streaming.spark.events import as_dicts

log = logging.getLogger("streaming.spark.price_minute")

JOB_NAME = "price_minute"
STREAM_NAME = "price_minute"
TOPIC = "market.coinbase.trades"
DLQ_TOPIC = "e1bank.dlq"
CHECKPOINT_VERSION = "v1"
USD_TO_AED = Decimal("3.6725")  # AED is pegged to the US dollar; USD-quoted pairs only
REQUIRED = ("trade_id", "product_id", "price", "size", "trade_ts")

Connect = Callable[[str], AbstractContextManager[psycopg.Connection[Any]]]
DlqWriter = Callable[[DataFrame, "PriceSettings"], int]
ProviderFactory = Callable[[Sequence[int]], wire.StaticSchemaProvider]


def _connect(dsn: str) -> AbstractContextManager[psycopg.Connection[Any]]:
    return psycopg.connect(dsn)


@dataclass(frozen=True)
class PriceSettings:
    """Runtime settings, read from the environment by :meth:`from_env`."""

    bootstrap: str = "localhost:9092"
    registry_url: str = "http://localhost:8081"
    dsn: str = "postgresql://e1bank:e1bank@localhost:5432/e1bank"
    topic: str = TOPIC
    dlq_topic: str = DLQ_TOPIC
    checkpoint_root: str = "checkpoints"
    checkpoint_version: str = CHECKPOINT_VERSION
    max_offsets_per_trigger: int = 20_000  # back-pressure: rows read per micro-batch at most
    starting_offsets: str = "earliest"
    fail_on_data_loss: bool = True
    watermark_delay_s: int = 120  # allowed lateness (P4 tab: watermark 2 minutes)
    window_s: int = 60  # tumbling window size; bars are truncated to the minute
    seen_retention_h: int = 24  # keep counted trades this long past the watermark
    latency_retention_days: int = 7

    @property
    def checkpoint_dir(self) -> str:
        return f"{self.checkpoint_root.rstrip('/')}/{JOB_NAME}/{self.checkpoint_version}"

    @property
    def ledger_job(self) -> str:
        """``ctl.stream_reconciliation`` job key: batch ids restart with a new checkpoint."""
        return f"{JOB_NAME}@{self.checkpoint_version}"

    @classmethod
    def from_env(cls) -> PriceSettings:
        return cls(
            bootstrap=os.environ.get("KAFKA_BOOTSTRAP", cls.bootstrap),
            registry_url=os.environ.get("SCHEMA_REGISTRY_URL", cls.registry_url),
            dsn=os.environ.get("E1BANK_DSN", cls.dsn),
            checkpoint_root=os.environ.get("E1_CHECKPOINT_ROOT", cls.checkpoint_root),
            checkpoint_version=os.environ.get(
                "E1_PRICE_CHECKPOINT_VERSION", cls.checkpoint_version
            ),
            max_offsets_per_trigger=int(
                os.environ.get("E1_MAX_OFFSETS_PER_TRIGGER", cls.max_offsets_per_trigger)
            ),
        )


# -- decode ---------------------------------------------------------------------------------

TRADE_SCHEMA = T.StructType(
    [
        T.StructField("status", T.StringType(), False),  # ok | dead
        T.StructField("failed_rule", T.StringType(), True),  # K01 | K02 | K04
        T.StructField("failure", T.StringType(), True),
        T.StructField("trade_id", T.StringType(), True),
        T.StructField("product_id", T.StringType(), True),
        T.StructField("price", T.DecimalType(18, 8), True),
        T.StructField("size", T.DecimalType(28, 10), True),
        T.StructField("trade_ts", T.TimestampType(), True),
        T.StructField("received_ts", T.TimestampType(), True),
        T.StructField("sequence_num", T.LongType(), True),
        T.StructField("event_type", T.StringType(), True),
        T.StructField("connection_id", T.StringType(), True),
    ]
)

DecodedTrade = tuple[
    str,
    str | None,
    str | None,
    str | None,
    str | None,
    Decimal | None,
    Decimal | None,
    datetime | None,
    datetime | None,
    int | None,
    str | None,
    str | None,
]


def _dead(rule: str, message: str) -> DecodedTrade:
    return ("dead", rule, message[:2000], None, None, None, None, None, None, None, None, None)


def _as_utc(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    if isinstance(value, int):  # timestamp-micros without logical type support
        return datetime(1970, 1, 1, tzinfo=UTC) + timedelta(microseconds=value)
    raise TypeError(f"not a timestamp: {value!r}")


def _quantize(value: Any, scale: int) -> Decimal:
    return Decimal(str(value)).quantize(Decimal(1).scaleb(-scale))


def decode_trade(data: bytes | None, provider: wire.StaticSchemaProvider) -> DecodedTrade:
    """Decode one framed CoinbaseTrade record. Never raises: failures come back ``dead``."""
    from fastavro import schemaless_reader

    if data is None:
        return _dead("K01", "empty message value")
    try:
        schema_id, body = wire.parse_header(data)
        entry = provider.get(schema_id)
        rec = schemaless_reader(io.BytesIO(body), entry.parsed, None)
    except Exception as exc:  # K01: undeserialisable
        return _dead("K01", f"{type(exc).__name__}: {exc}")
    if not isinstance(rec, dict):
        return _dead("K01", f"schema decoded to {type(rec).__name__}, not a record")
    missing = [k for k in REQUIRED if rec.get(k) in (None, "")]
    if missing:
        return _dead("K02", f"missing fields: {', '.join(missing)}")
    try:
        price = _quantize(rec["price"], 8)
        size = _quantize(rec["size"], 10)
        trade_ts = _as_utc(rec["trade_ts"])
        received = _as_utc(rec.get("received_ts"))
    except Exception as exc:
        return _dead("K02", f"bad value: {type(exc).__name__}: {exc}")
    if price <= 0 or size <= 0:
        return _dead("K04", f"price {price} and size {size} must be above zero")
    seq = rec.get("sequence_num")
    conn_id = rec.get("connection_id")
    return (
        "ok",
        None,
        None,
        str(rec["trade_id"]),
        str(rec["product_id"]),
        price,
        size,
        trade_ts,
        received,
        int(seq) if seq is not None else None,
        str(rec["event_type"]) if rec.get("event_type") is not None else None,
        str(conn_id) if conn_id is not None else None,
    )


def schema_ids(raw: DataFrame) -> list[int]:
    """Distinct Confluent schema ids named by the values of one micro-batch."""
    framed = (F.length("value") >= wire.HEADER_LEN) & (
        F.hex(F.substring("value", 1, 1)) == F.lit("00")
    )
    sid = F.conv(F.hex(F.substring("value", 2, 4)), 16, 10).cast("int")
    ids = raw.select(F.when(F.col("value").isNotNull() & framed, sid).alias("sid"))
    return sorted(int(r["sid"]) for r in ids.where("sid IS NOT NULL").distinct().collect())


def decode_batch(raw: DataFrame, provider: wire.StaticSchemaProvider) -> DataFrame:
    """Flatten a raw Kafka batch (topic, partition, offset, timestamp, value) to trade rows."""

    def _decode(value: bytearray | None) -> DecodedTrade:
        return decode_trade(bytes(value) if value is not None else None, provider)

    udf = F.udf(_decode, TRADE_SCHEMA)
    return raw.withColumn("t", udf(F.col("value"))).select(
        "topic",
        "partition",
        "offset",
        F.col("timestamp").alias("kafka_ts"),
        "key",
        "value",
        "t.*",
    )


# -- split and dedup (pure DataFrame logic) ----------------------------------------------------


def split_late(valid: DataFrame, watermark: datetime | None) -> tuple[DataFrame, DataFrame]:
    """``(on_time, late)``: a trade is late when its event time is before the watermark."""
    if watermark is None:
        return valid, valid.limit(0)
    wm = F.lit(watermark.astimezone(UTC)).cast("timestamp")
    return valid.where(F.col("trade_ts") >= wm), valid.where(F.col("trade_ts") < wm)


def dedup_batch(trades: DataFrame) -> DataFrame:
    """One row per ``(product_id, trade_id)`` in the batch, keeping the first offset."""
    order = Window.partitionBy("product_id", "trade_id").orderBy("partition", "offset")
    return trades.withColumn("_rn", F.row_number().over(order)).where("_rn = 1").drop("_rn")


def minute_of(col: str) -> SparkColumn:
    """Tumbling 1-minute window start (the bar key)."""
    return F.date_trunc("minute", F.col(col))


# -- dead letters ------------------------------------------------------------------------------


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
    """Dead letters in the ``e1bank.dlq`` JSON shape; ``dlq_id`` is stable across retries."""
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


def write_dlq_kafka(letters: DataFrame, settings: PriceSettings) -> int:
    """Write dead letters to ``e1bank.dlq`` with an idempotent producer; returns the count."""
    records = dlq_records(letters).persist()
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


# -- Postgres sink -----------------------------------------------------------------------------


def current_watermark(conn: psycopg.Connection[Any], job: str = JOB_NAME) -> datetime | None:
    row = conn.execute(
        "SELECT watermark_ts FROM ctl.stream_watermark WHERE job_name = %s", (job,)
    ).fetchone()
    return _as_utc(row[0]) if row else None


INSERT_SEEN = """
INSERT INTO gold.price_trade_seen
    (product_id, trade_id, trade_ts, price, size, kafka_partition, kafka_offset)
SELECT * FROM unnest(%s::text[], %s::text[], %s::timestamptz[], %s::numeric[], %s::numeric[],
                     %s::int[], %s::bigint[])
ON CONFLICT (product_id, trade_id) DO NOTHING
RETURNING product_id, trade_id, kafka_partition
"""

REBUILD_BARS = """
WITH touched AS (
    SELECT DISTINCT p AS product_id, m AS minute_ts
    FROM unnest(%(products)s::text[], %(minutes)s::timestamptz[]) AS u(p, m)
), trades AS (
    SELECT s.product_id, date_trunc('minute', s.trade_ts) AS minute_ts, s.trade_ts,
           s.trade_id, s.price, s.size
    FROM gold.price_trade_seen s
    JOIN touched t
      ON t.product_id = s.product_id
     AND s.trade_ts >= t.minute_ts AND s.trade_ts < t.minute_ts + interval '1 minute'
), bars AS (
    SELECT product_id, minute_ts,
           (array_agg(price ORDER BY trade_ts, length(trade_id), trade_id))[1] AS open,
           max(price) AS high,
           min(price) AS low,
           (array_agg(price ORDER BY trade_ts DESC, length(trade_id) DESC, trade_id DESC))[1]
               AS close,
           sum(size) AS volume,
           round(sum(price * size) / sum(size), 8) AS vwap,
           count(*)::int AS trade_count,
           min(trade_ts) AS first_trade_ts,
           max(trade_ts) AS last_trade_ts
    FROM trades
    GROUP BY product_id, minute_ts
)
INSERT INTO gold.price_minute_live AS t
    (product_id, minute_ts, open, high, low, close, volume, vwap, trade_count, close_aed,
     first_trade_ts, last_trade_ts, is_final, updated_at)
SELECT product_id, minute_ts, open, high, low, close, volume, vwap, trade_count,
       round(close * %(peg)s, 8), first_trade_ts, last_trade_ts,
       minute_ts + make_interval(secs => %(window_s)s) <= %(watermark)s::timestamptz, now()
FROM bars
ON CONFLICT (product_id, minute_ts) DO UPDATE SET
    open = excluded.open, high = excluded.high, low = excluded.low, close = excluded.close,
    volume = excluded.volume, vwap = excluded.vwap, trade_count = excluded.trade_count,
    close_aed = excluded.close_aed, first_trade_ts = excluded.first_trade_ts,
    last_trade_ts = excluded.last_trade_ts, updated_at = now()
WHERE (t.open, t.high, t.low, t.close, t.volume, t.vwap, t.trade_count)
      IS DISTINCT FROM
      (excluded.open, excluded.high, excluded.low, excluded.close, excluded.volume,
       excluded.vwap, excluded.trade_count)
"""

INSERT_LATE = """
INSERT INTO gold.late_price_event
    (product_id, trade_id, trade_ts, arrived_ts, lateness_s, price, size, watermark_ts,
     kafka_partition, kafka_offset)
SELECT u.p, u.t, u.ts, %s, greatest(0, extract(epoch FROM (%s - u.ts)))::int, u.price,
       u.size, %s, u.part, u.off
FROM unnest(%s::text[], %s::text[], %s::timestamptz[], %s::numeric[], %s::numeric[],
            %s::int[], %s::bigint[]) AS u(p, t, ts, price, size, part, off)
WHERE NOT EXISTS (
    SELECT 1 FROM gold.price_trade_seen s WHERE s.product_id = u.p AND s.trade_id = u.t
)
ON CONFLICT (product_id, trade_id) DO NOTHING
RETURNING kafka_partition
"""

UPSERT_WATERMARK = """
INSERT INTO ctl.stream_watermark (job_name, max_event_ts, watermark_ts, delay_s, updated_at)
VALUES (%(job)s, %(max_ts)s, %(max_ts)s::timestamptz - make_interval(secs => %(delay)s),
        %(delay)s, now())
ON CONFLICT (job_name) DO UPDATE SET
    max_event_ts = greatest(ctl.stream_watermark.max_event_ts, excluded.max_event_ts),
    watermark_ts = greatest(ctl.stream_watermark.max_event_ts, excluded.max_event_ts)
                   - make_interval(secs => excluded.delay_s),
    delay_s = excluded.delay_s,
    updated_at = now()
RETURNING watermark_ts
"""

FINALIZE = """
UPDATE gold.price_minute_live
SET is_final = true, updated_at = now()
WHERE NOT is_final AND minute_ts + make_interval(secs => %s) <= %s
"""

INSERT_LATENCY = """
INSERT INTO gold.stream_latency (stream, event_ref, commit_ts, kafka_ts, sink_ts, latency_ms)
SELECT %s, u.ref, u.commit_ts, u.kafka_ts, %s,
       greatest(0, (extract(epoch FROM (%s - u.commit_ts)) * 1000))::int
FROM unnest(%s::text[], %s::timestamptz[], %s::timestamptz[]) AS u(ref, commit_ts, kafka_ts)
ON CONFLICT (stream, event_ref) DO NOTHING
"""

INSERT_RECONCILIATION = """
INSERT INTO ctl.stream_reconciliation
    (job_name, batch_id, topic, partition, start_offset, end_offset, messages_in, rows_applied,
     rows_skipped_older, rows_duplicate, rows_dlq, balanced)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (job_name, batch_id, topic, partition) DO NOTHING
"""


@dataclass
class PartitionCounts:
    """Outcome counts for one topic partition in one batch (reconciliation row)."""

    topic: str
    partition: int
    start_offset: int
    end_offset: int
    messages_in: int = 0
    applied: int = 0
    late: int = 0
    duplicate: int = 0
    dead: int = 0

    @property
    def balanced(self) -> bool:
        return self.messages_in == self.applied + self.late + self.duplicate + self.dead


@dataclass
class BatchResult:
    """What one micro-batch did; logged as one JSON line."""

    batch_id: int
    read: int = 0
    dead_letters: int = 0
    on_time: int = 0
    applied: int = 0
    late: int = 0
    duplicates: int = 0
    bars_written: int = 0
    finalized: int = 0
    watermark_before: datetime | None = None
    watermark_after: datetime | None = None
    balanced: bool = True
    seconds: float = 0.0
    partitions: list[PartitionCounts] = field(default_factory=list)

    def as_json(self) -> str:
        body = {k: v for k, v in self.__dict__.items() if k != "partitions"}
        return json.dumps({"job": JOB_NAME, **body}, sort_keys=True, default=str)


def _columns(rows: Sequence[Mapping[str, Any]], *names: str) -> list[list[Any]]:
    return [[r[n] for r in rows] for n in names]


def apply_trades(
    conn: psycopg.Connection[Any],
    on_time: Sequence[Mapping[str, Any]],
    late: Sequence[Mapping[str, Any]],
    settings: PriceSettings,
    watermark_before: datetime | None,
    now: datetime,
    result: BatchResult,
    counts: dict[tuple[str, int], PartitionCounts],
) -> None:
    """All Postgres writes for one batch; the caller owns the transaction."""
    conn.execute("SET LOCAL TIME ZONE 'UTC'")
    applied_by_part: Counter[int] = Counter()
    touched: set[tuple[str, datetime]] = set()
    new_keys: set[tuple[str, str]] = set()
    if on_time:
        cur = conn.execute(
            INSERT_SEEN,
            _columns(
                on_time,
                "product_id",
                "trade_id",
                "trade_ts",
                "price",
                "size",
                "partition",
                "offset",
            ),
        )
        for product_id, trade_id, part in cur.fetchall():
            applied_by_part[int(part)] += 1
            new_keys.add((str(product_id), str(trade_id)))
        for r in on_time:
            if (r["product_id"], r["trade_id"]) in new_keys:
                touched.add((r["product_id"], r["trade_ts"].replace(second=0, microsecond=0)))
    result.applied = sum(applied_by_part.values())

    late_by_part: Counter[int] = Counter()
    if late and watermark_before is not None:
        cur = conn.execute(
            INSERT_LATE,
            [
                now,
                now,
                watermark_before,
                *_columns(
                    late,
                    "product_id",
                    "trade_id",
                    "trade_ts",
                    "price",
                    "size",
                    "partition",
                    "offset",
                ),
            ],
        )
        for (part,) in cur.fetchall():
            late_by_part[int(part)] += 1
    result.late = sum(late_by_part.values())

    max_ts = max((r["trade_ts"] for r in on_time), default=None)
    watermark_after = watermark_before
    if max_ts is not None:
        row = conn.execute(
            UPSERT_WATERMARK,
            {"job": JOB_NAME, "max_ts": max_ts, "delay": settings.watermark_delay_s},
        ).fetchone()
        watermark_after = _as_utc(row[0]) if row else watermark_before
    result.watermark_after = watermark_after

    if touched:
        products = [p for p, _ in sorted(touched)]
        minutes = [m for _, m in sorted(touched)]
        cur = conn.execute(
            REBUILD_BARS,
            {
                "products": products,
                "minutes": minutes,
                "peg": USD_TO_AED,
                "window_s": settings.window_s,
                "watermark": watermark_after,
            },
        )
        result.bars_written = cur.rowcount
    if watermark_after is not None:
        cur = conn.execute(FINALIZE, (settings.window_s, watermark_after))
        result.finalized = cur.rowcount
        conn.execute(
            "DELETE FROM gold.price_trade_seen WHERE trade_ts < %s",
            (watermark_after - timedelta(hours=settings.seen_retention_h),),
        )

    fresh = [r for r in on_time if (r["product_id"], r["trade_id"]) in new_keys]
    if fresh:
        conn.execute(
            INSERT_LATENCY,
            [
                STREAM_NAME,
                now,
                now,
                [f"{r['product_id']}:{r['trade_id']}" for r in fresh],
                [r["received_ts"] or r["kafka_ts"] for r in fresh],
                [r["kafka_ts"] for r in fresh],
            ],
        )
    conn.execute(
        "DELETE FROM gold.stream_latency WHERE stream = %s AND sink_ts < %s",
        (STREAM_NAME, now - timedelta(days=settings.latency_retention_days)),
    )

    for (_, part), pc in counts.items():
        pc.applied = applied_by_part.get(part, 0)
        pc.late = late_by_part.get(part, 0)
        pc.duplicate = pc.messages_in - pc.applied - pc.late - pc.dead
    with conn.cursor() as cur:
        cur.executemany(
            INSERT_RECONCILIATION,
            [
                (
                    settings.ledger_job,
                    result.batch_id,
                    pc.topic,
                    pc.partition,
                    pc.start_offset,
                    pc.end_offset,
                    pc.messages_in,
                    pc.applied,
                    pc.late,
                    pc.duplicate,
                    pc.dead,
                    pc.balanced and pc.duplicate >= 0,
                )
                for pc in counts.values()
            ],
        )


def partition_counts(decoded: DataFrame) -> dict[tuple[str, int], PartitionCounts]:
    """Messages in, dead letters and offset range per topic partition."""
    rows = (
        decoded.groupBy("topic", "partition")
        .agg(
            F.count(F.lit(1)).alias("n"),
            F.sum(F.when(F.col("status") != "ok", 1).otherwise(0)).alias("dead"),
            F.min("offset").alias("lo"),
            F.max("offset").alias("hi"),
        )
        .collect()
    )
    return {
        (str(r["topic"]), int(r["partition"])): PartitionCounts(
            topic=str(r["topic"]),
            partition=int(r["partition"]),
            start_offset=int(r["lo"]),
            end_offset=int(r["hi"]) + 1,
            messages_in=int(r["n"]),
            dead=int(r["dead"] or 0),
        )
        for r in rows
    }


def default_provider_factory(settings: PriceSettings) -> ProviderFactory:
    fetch = wire.registry_fetcher(settings.registry_url)
    return lambda ids: wire.fetch_schemas(ids, fetch)


TRADE_COLS = (
    "topic",
    "partition",
    "offset",
    "kafka_ts",
    "trade_id",
    "product_id",
    "price",
    "size",
    "trade_ts",
    "received_ts",
)


def process_batch(
    batch: DataFrame,
    batch_id: int,
    settings: PriceSettings,
    *,
    provider_factory: ProviderFactory | None = None,
    dlq_writer: DlqWriter = write_dlq_kafka,
    connect: Connect = _connect,
    now: datetime | None = None,
) -> BatchResult:
    """The ``foreachBatch`` body. Safe to re-run for the same batch (retries, replays)."""
    started = time.monotonic()
    result = BatchResult(batch_id=batch_id)
    factory = provider_factory or default_provider_factory(settings)
    decoded = decode_batch(batch, factory(schema_ids(batch))).persist()
    try:
        counts = partition_counts(decoded)
        result.read = sum(c.messages_in for c in counts.values())
        if result.read == 0:
            return result
        result.dead_letters = dlq_writer(decoded.where(F.col("status") != "ok"), settings)
        valid = decoded.where(F.col("status") == "ok").select(*TRADE_COLS)
        stamp = now or datetime.now(UTC)
        with connect(settings.dsn) as conn:
            watermark = current_watermark(conn)
            result.watermark_before = watermark
            on_time_df, late_df = split_late(valid, watermark)
            on_time = as_dicts(dedup_batch(on_time_df))
            late = as_dicts(dedup_batch(late_df))
            result.on_time = len(on_time)
            apply_trades(conn, on_time, late, settings, watermark, stamp, result, counts)
        result.partitions = list(counts.values())
        result.duplicates = sum(c.duplicate for c in result.partitions)
        result.balanced = all(c.balanced and c.duplicate >= 0 for c in result.partitions)
        if not result.balanced:
            log.error("batch %d does not reconcile: %s", batch_id, result.partitions)
        return result
    finally:
        decoded.unpersist()
        result.seconds = round(time.monotonic() - started, 3)
        log.info(result.as_json())


# -- streaming entry point ---------------------------------------------------------------------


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


def read_trades(spark: SparkSession, settings: PriceSettings) -> DataFrame:
    """Kafka source over the trades topic, with back-pressure."""
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.bootstrap)
        .option("subscribe", settings.topic)
        .option("startingOffsets", settings.starting_offsets)
        .option("maxOffsetsPerTrigger", str(settings.max_offsets_per_trigger))
        .option("failOnDataLoss", str(settings.fail_on_data_loss).lower())
        .load()
        .select("topic", "partition", "offset", "timestamp", "key", "value")
    )


def start(
    spark: SparkSession,
    settings: PriceSettings,
    *,
    available_now: bool = True,
    processing_time: str = "2 seconds",
) -> StreamingQuery:
    """Create the sink tables if needed and start the streaming query."""
    with _connect(settings.dsn) as conn:
        ensure_tables(conn)

    def _each(batch: DataFrame, batch_id: int) -> None:
        process_batch(batch, batch_id, settings)

    writer = (
        read_trades(spark, settings)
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
    parser.add_argument("--processing-time", default="2 seconds", help="continuous trigger")
    parser.add_argument("--timeout-s", type=float, default=None, help="stop after this long")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    settings = PriceSettings.from_env()
    spark = build_session()
    query = start(
        spark, settings, available_now=args.available_now, processing_time=args.processing_time
    )
    if args.timeout_s is not None and not args.available_now:
        query.awaitTermination(args.timeout_s)
        query.stop()
    else:
        query.awaitTermination()
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())


__all__ = [
    "BatchResult",
    "PartitionCounts",
    "PriceSettings",
    "apply_trades",
    "build_session",
    "current_watermark",
    "decode_batch",
    "decode_trade",
    "dedup_batch",
    "dlq_records",
    "ensure_tables",
    "minute_of",
    "process_batch",
    "read_trades",
    "schema_ids",
    "split_late",
    "start",
    "write_dlq_kafka",
]
