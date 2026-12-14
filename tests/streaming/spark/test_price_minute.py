"""price_minute on static batches with local Spark: decode, late split, dedup, OHLCV bars.

The database tests run the whole ``foreachBatch`` body against a throwaway Postgres
database (``pg_dsn``), with dead letters captured in memory instead of Kafka.
"""

from __future__ import annotations

import io
import json
from collections import defaultdict
from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("pyspark")

from streaming.spark import price_minute as pm
from streaming.spark import wire

pytestmark = pytest.mark.spark

SCHEMA_ID = 21
SCHEMA_TEXT = (
    Path(__file__).resolve().parents[3] / "streaming/schemas/coinbase_trade.avsc"
).read_text()
T0 = datetime(2026, 12, 11, 9, 30, tzinfo=UTC)
CONN = "00000000-0000-0000-0000-000000000001"

Trade = tuple[str, str, str, str, datetime]  # trade_id, product, price, size, trade_ts
Raw = tuple[str, int, int, datetime, bytes | None, bytes | None]


@pytest.fixture(scope="module")
def encode() -> Callable[[Trade], bytes]:
    fastavro = pytest.importorskip("fastavro")
    parsed = fastavro.parse_schema(json.loads(SCHEMA_TEXT))

    def _encode(t: Trade) -> bytes:
        trade_id, product, price, size, ts = t
        buf = io.BytesIO()
        fastavro.schemaless_writer(
            buf,
            parsed,
            {
                "trade_id": trade_id,
                "product_id": product,
                "price": Decimal(price),
                "size": Decimal(size),
                "maker_side": "BUY",
                "trade_ts": ts,
                "message_ts": ts,
                "received_ts": ts + timedelta(milliseconds=50),
                "sequence_num": 1,
                "event_type": "update",
                "connection_id": CONN,
            },
        )
        return wire.frame(SCHEMA_ID, buf.getvalue())

    return _encode


@pytest.fixture(scope="module")
def provider() -> wire.StaticSchemaProvider:
    return wire.StaticSchemaProvider(raw={SCHEMA_ID: SCHEMA_TEXT})


@pytest.fixture
def kafka_batch(spark: Any) -> Callable[[list[Raw]], Any]:
    from pyspark.sql import types as T

    schema = T.StructType(
        [
            T.StructField("topic", T.StringType()),
            T.StructField("partition", T.IntegerType()),
            T.StructField("offset", T.LongType()),
            T.StructField("timestamp", T.TimestampType()),
            T.StructField("key", T.BinaryType()),
            T.StructField("value", T.BinaryType()),
        ]
    )

    def _make(rows: list[Raw]) -> Any:
        return spark.createDataFrame(rows, schema)

    return _make


def messages(encode: Callable[[Trade], bytes], trades: list[Trade], start: int = 0) -> list[Raw]:
    """Trades as Kafka rows, round-robin over three partitions with increasing offsets."""
    out: list[Raw] = []
    for i, t in enumerate(trades, start=start):
        out.append((pm.TOPIC, i % 3, i // 3, t[4], t[1].encode(), encode(t)))
    return out


def expected_bars(trades: list[Trade]) -> dict[tuple[str, datetime], dict[str, Any]]:
    """Reference OHLCV per product and minute, deduplicated on (product, trade_id)."""
    unique: dict[tuple[str, str], Trade] = {}
    for t in trades:
        unique.setdefault((t[1], t[0]), t)
    groups: dict[tuple[str, datetime], list[Trade]] = defaultdict(list)
    for t in unique.values():
        groups[(t[1], t[4].replace(second=0, microsecond=0))].append(t)
    out: dict[tuple[str, datetime], dict[str, Any]] = {}
    q8 = Decimal("0.00000001")
    for key, items in groups.items():
        items.sort(key=lambda t: (t[4], len(t[0]), t[0]))
        prices = [Decimal(t[2]) for t in items]
        sizes = [Decimal(t[3]) for t in items]
        volume = sum(sizes, Decimal(0))
        vwap = sum((p * s for p, s in zip(prices, sizes, strict=True)), Decimal(0)) / volume
        close = prices[-1]
        out[key] = {
            "open": prices[0],
            "high": max(prices),
            "low": min(prices),
            "close": close,
            "volume": volume,
            "vwap": vwap.quantize(q8, ROUND_HALF_UP),
            "trade_count": len(items),
            "close_aed": (close * Decimal("3.6725")).quantize(q8, ROUND_HALF_UP),
        }
    return out


# -- pure logic --------------------------------------------------------------------------------


def test_decode_valid_and_dead_letters(
    encode: Callable[[Trade], bytes], provider: wire.StaticSchemaProvider
) -> None:
    ok = pm.decode_trade(encode(("1", "BTC-USD", "97000.5", "0.01", T0)), provider)
    assert ok[0] == "ok"
    assert ok[3:8] == ("1", "BTC-USD", Decimal("97000.50000000"), Decimal("0.0100000000"), T0)
    assert pm.decode_trade(b"not avro", provider)[:2] == ("dead", "K01")
    assert pm.decode_trade(None, provider)[:2] == ("dead", "K01")
    assert pm.decode_trade(wire.frame(99, b"x"), provider)[:2] == ("dead", "K01")
    assert pm.decode_trade(encode(("2", "BTC-USD", "0", "1", T0)), provider)[:2] == (
        "dead",
        "K04",
    )
    assert pm.decode_trade(encode(("", "BTC-USD", "1", "1", T0)), provider)[:2] == ("dead", "K02")


def test_late_split_uses_the_watermark_at_batch_start(
    spark: Any,
    kafka_batch: Callable[[list[Raw]], Any],
    encode: Callable[[Trade], bytes],
    provider: wire.StaticSchemaProvider,
) -> None:
    trades = [
        ("1", "BTC-USD", "100", "1", T0 + timedelta(seconds=30)),
        ("2", "BTC-USD", "101", "1", T0 - timedelta(seconds=90)),  # 90 s behind the max
        ("3", "BTC-USD", "102", "1", T0 - timedelta(seconds=180)),  # 3 min behind
    ]
    valid = pm.decode_batch(kafka_batch(messages(encode, trades)), provider)
    watermark = T0 + timedelta(seconds=30) - timedelta(minutes=2)
    on_time, late = pm.split_late(valid.where("status = 'ok'"), watermark)
    assert sorted(r["trade_id"] for r in on_time.collect()) == ["1", "2"]
    assert [r["trade_id"] for r in late.collect()] == ["3"]
    everything, none = pm.split_late(valid, None)
    assert everything.count() == 3 and none.count() == 0


def test_dedup_keeps_one_row_per_product_and_trade(
    spark: Any,
    kafka_batch: Callable[[list[Raw]], Any],
    encode: Callable[[Trade], bytes],
    provider: wire.StaticSchemaProvider,
) -> None:
    t = ("7", "ETH-USD", "3650", "1", T0)
    same_id_other_product = ("7", "BTC-USD", "97000", "1", T0)
    rows = messages(encode, [t, t, same_id_other_product, t])
    deduped = pm.dedup_batch(pm.decode_batch(kafka_batch(rows), provider))
    got = sorted((r["product_id"], r["trade_id"], r["offset"]) for r in deduped.collect())
    assert got == [("BTC-USD", "7", 0), ("ETH-USD", "7", 0)]


def test_dlq_records_are_stable_per_offset(
    spark: Any, kafka_batch: Callable[[list[Raw]], Any], provider: wire.StaticSchemaProvider
) -> None:
    rows: list[Raw] = [(pm.TOPIC, 1, 42, T0, b"k", b"garbage")]
    letters = pm.decode_batch(kafka_batch(rows), provider)
    first = [json.loads(r["value"]) for r in pm.dlq_records(letters).collect()]
    second = [json.loads(r["value"]) for r in pm.dlq_records(letters).collect()]
    assert first[0]["dlq_id"] == second[0]["dlq_id"]
    assert first[0]["failed_rule"] == "K01" and first[0]["source_offset"] == 42
    assert first[0]["job_name"] == "price_minute"


# -- the foreachBatch body against Postgres ----------------------------------------------------


class Dlq:
    def __init__(self) -> None:
        self.records: list[dict[str, Any]] = []

    def __call__(self, letters: Any, _settings: pm.PriceSettings) -> int:
        rows = [json.loads(r["value"]) for r in pm.dlq_records(letters).collect()]
        self.records.extend(rows)
        return len(rows)


def run_batch(
    batch: Any,
    batch_id: int,
    dsn: str,
    provider: wire.StaticSchemaProvider,
    dlq: Dlq,
    now: datetime,
) -> pm.BatchResult:
    settings = replace(pm.PriceSettings(), dsn=dsn)
    return pm.process_batch(
        batch,
        batch_id,
        settings,
        provider_factory=lambda _ids: provider,
        dlq_writer=dlq,
        now=now,
    )


def bars(dsn: str) -> dict[tuple[str, datetime], dict[str, Any]]:
    import psycopg

    with psycopg.connect(dsn) as conn:
        rows = conn.execute(
            """SELECT product_id, minute_ts, open, high, low, close, volume, vwap, trade_count,
                      close_aed, is_final
               FROM gold.price_minute_live"""
        ).fetchall()
    keys = ("open", "high", "low", "close", "volume", "vwap", "trade_count", "close_aed")
    return {
        (r[0], r[1].astimezone(UTC)): {**dict(zip(keys, r[2:10], strict=True)), "is_final": r[10]}
        for r in rows
    }


def strip_final(b: dict[tuple[str, datetime], dict[str, Any]]) -> dict[Any, dict[str, Any]]:
    return {k: {f: v for f, v in d.items() if f != "is_final"} for k, d in b.items()}


@pytest.fixture
def db(pg_dsn: str) -> str:
    import psycopg

    from streaming.ops.ddl import ensure_tables

    with psycopg.connect(pg_dsn) as conn:
        ensure_tables(conn)
    return pg_dsn


@pytest.mark.db
def test_bars_late_events_dedup_and_reconciliation(
    db: str,
    kafka_batch: Callable[[list[Raw]], Any],
    encode: Callable[[Trade], bytes],
    provider: wire.StaticSchemaProvider,
) -> None:
    import psycopg

    dlq = Dlq()
    m0, m1 = T0, T0 + timedelta(minutes=1)
    batch1: list[Trade] = [
        # arrive out of order: open/close follow trade time, not arrival
        ("12", "BTC-USD", "97010", "0.5", m0 + timedelta(seconds=40)),
        ("10", "BTC-USD", "97000", "0.1", m0 + timedelta(seconds=5)),
        ("11", "BTC-USD", "97050", "0.2", m0 + timedelta(seconds=20)),
        ("13", "BTC-USD", "96990", "1.0", m1 + timedelta(seconds=10)),
        ("500", "ETH-USD", "3650.12", "1.25", m1 + timedelta(seconds=30)),
        ("11", "BTC-USD", "97050", "0.2", m0 + timedelta(seconds=20)),  # duplicate in batch
    ]
    rows = messages(encode, batch1)
    rows.append((pm.TOPIC, 2, 10, T0, b"BTC-USD", b"garbage"))  # dead letter
    r1 = run_batch(kafka_batch(rows), 0, db, provider, dlq, m1 + timedelta(seconds=31))
    assert (r1.read, r1.dead_letters, r1.applied, r1.late, r1.duplicates) == (7, 1, 5, 0, 1)
    assert r1.balanced
    assert r1.watermark_before is None
    assert r1.watermark_after == m1 + timedelta(seconds=30) - timedelta(minutes=2)
    assert strip_final(bars(db)) == expected_bars(batch1)
    assert bars(db)[("BTC-USD", m0)]["open"] == Decimal("97000")
    assert bars(db)[("BTC-USD", m0)]["close"] == Decimal("97010")
    assert [d["failed_rule"] for d in dlq.records] == ["K01"]

    # Batch 2: a reconnect snapshot repeats trades 12 and 13; one trade 90 s behind the
    # stream's max event time is still inside the watermark and is counted; one 3 min behind
    # is late. A trade at m1+150 s moves the watermark past the end of minute m0.
    late_90 = ("14", "BTC-USD", "97100", "0.3", m1 + timedelta(seconds=30 - 90))
    late_180 = ("15", "BTC-USD", "90000", "9", m1 + timedelta(seconds=30 - 180))
    batch2: list[Trade] = [
        batch1[0],
        batch1[3],
        late_90,
        late_180,
        ("16", "BTC-USD", "97200", "0.4", m1 + timedelta(seconds=150)),
    ]
    now2 = m1 + timedelta(seconds=155)
    r2 = run_batch(kafka_batch(messages(encode, batch2, start=30)), 1, db, provider, dlq, now2)
    assert (r2.read, r2.applied, r2.late, r2.duplicates, r2.dead_letters) == (5, 2, 1, 2, 0)
    assert r2.balanced

    counted = [*batch1, late_90, batch2[4]]
    got = bars(db)
    assert strip_final(got) == expected_bars(counted)
    assert got[("BTC-USD", m0)]["trade_count"] == 4  # 10, 11, 12 and the 90 s-late 14
    assert got[("BTC-USD", m0)]["high"] == Decimal("97100")
    # watermark m1+30s after batch 2 → m1+150-120 = m1+30s: minute m0 is final, m1 is not
    assert got[("BTC-USD", m0)]["is_final"] and not got[("BTC-USD", m1)]["is_final"]

    with psycopg.connect(db) as conn:
        late = conn.execute(
            "SELECT trade_id, lateness_s, watermark_ts FROM gold.late_price_event"
        ).fetchall()
        ledger = conn.execute(
            """SELECT batch_id, sum(messages_in), sum(rows_applied), sum(rows_skipped_older),
                      sum(rows_duplicate), sum(rows_dlq), bool_and(balanced)
               FROM ctl.stream_reconciliation GROUP BY batch_id ORDER BY batch_id"""
        ).fetchall()
        latency = conn.execute(
            "SELECT count(*), min(latency_ms) FROM gold.stream_latency"
            " WHERE stream = 'price_minute'"
        ).fetchone()
        wm = conn.execute("SELECT max_event_ts, watermark_ts FROM ctl.stream_watermark").fetchone()
    assert late == [("15", int((now2 - late_180[4]).total_seconds()), r1.watermark_after)]
    assert ledger == [(0, 7, 5, 0, 1, 1, True), (1, 5, 2, 1, 2, 0, True)]
    assert latency is not None and latency[0] == 7 and latency[1] >= 0
    assert wm is not None and wm[0] == m1 + timedelta(seconds=150)

    # A retried batch (same id, same rows) and an offset-reset replay change no bar.
    before = bars(db)
    retry = run_batch(kafka_batch(messages(encode, batch2, start=30)), 1, db, provider, dlq, now2)
    replay = run_batch(kafka_batch(messages(encode, batch1)), 7, db, provider, dlq, now2)
    assert bars(db) == before
    assert retry.applied == 0 and retry.bars_written == 0
    # Replayed batch-1 trades are now behind the watermark: already counted, so duplicates.
    assert replay.applied == 0 and replay.late == 0 and replay.balanced


@pytest.mark.db
def test_empty_batch_writes_nothing(
    db: str, kafka_batch: Callable[[list[Raw]], Any], provider: wire.StaticSchemaProvider
) -> None:
    import psycopg

    result = run_batch(kafka_batch([]), 0, db, provider, Dlq(), T0)
    assert result.read == 0
    with psycopg.connect(db) as conn:
        n = conn.execute("SELECT count(*) FROM ctl.stream_reconciliation").fetchone()
    assert n == (0,)
