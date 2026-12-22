"""Pure DataFrame logic of cdc_to_silver on static batches (local Spark, no Kafka/Delta)."""

from __future__ import annotations

import json
from decimal import Decimal
from typing import Any

import pytest

from tests.streaming.spark.conftest import row

pytestmark = pytest.mark.spark
pytest.importorskip("pyspark")
pytest.importorskip("fastavro")

from pyspark.sql import DataFrame, Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from streaming.spark import transform  # noqa: E402
from streaming.spark.config import TABLES, TRANSACTION  # noqa: E402

TOPIC = TRANSACTION.topic


def _classify(raw: DataFrame, provider: Any) -> DataFrame:
    return transform.classify(transform.decode_batch(raw, provider), TABLES)


def _silver(classified: DataFrame) -> DataFrame:
    return transform.latest_per_key(
        transform.to_silver(transform.valid_events(classified), TRANSACTION), TRANSACTION
    )


def reference_merge(current: DataFrame | None, incoming: DataFrame) -> DataFrame:
    """What the Delta MERGE does: a stored row changes only for a strictly higher LSN."""
    tagged = incoming.withColumn("_prio", F.lit(1))
    if current is not None:
        tagged = current.withColumn("_prio", F.lit(0)).unionByName(tagged)
    w = Window.partitionBy(TRANSACTION.key).orderBy(F.col("_lsn").desc(), F.col("_prio").asc())
    return tagged.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn", "_prio")


def test_batch_schema_ids(raw_batch: Any, encode: Any) -> None:
    key, value = encode(1, "c", 10, after=row(1))
    raw = raw_batch([(TOPIC, 0, 0, key, value), (TOPIC, 0, 1, b"junk", b"junk")])
    assert transform.batch_schema_ids(raw) == [11, 12]


def test_newest_lsn_wins_regardless_of_offset_order(
    raw_batch: Any, encode: Any, provider: Any
) -> None:
    # The newer change (LSN 300) arrives at a LOWER offset than the older one (LSN 200).
    k1, v_new = encode(1, "u", 300, after=row(1, balance="900.00"))
    _, v_old = encode(1, "u", 200, after=row(1, balance="500.00"))
    k2, v2 = encode(2, "c", 150, after=row(2))
    raw = raw_batch([(TOPIC, 0, 5, k1, v_new), (TOPIC, 0, 9, k1, v_old), (TOPIC, 0, 6, k2, v2)])
    out = {r["trans_id"]: r for r in _silver(_classify(raw, provider)).collect()}
    assert set(out) == {1, 2}
    assert out[1]["balance_czk"] == Decimal("900.00")
    assert out[1]["_lsn"] == 300
    assert out[1]["_kafka_offset"] == 5


def test_typed_columns_and_metadata(raw_batch: Any, encode: Any, provider: Any) -> None:
    key, value = encode(3, "c", 10, after=row(3, amount="12.50", bank=" ", account="12345678"))
    raw = raw_batch([(TOPIC, 2, 7, key, value)])
    (r,) = _silver(_classify(raw, provider)).collect()
    assert str(r["trans_date"]) == "2021-01-01"
    assert r["amount_czk"] == Decimal("12.50")
    assert r["counterparty_bank"] is None  # blank → null
    assert r["counterparty_account"] == "12345678"
    assert (r["_op"], r["_kafka_topic"], r["_kafka_partition"], r["_is_deleted"]) == (
        "c",
        TOPIC,
        2,
        False,
    )
    assert r["_commit_ts"] is not None
    assert [f.name for f in _silver(_classify(raw, provider)).schema.fields] == [
        *(c.name for c in TRANSACTION.columns),
        *(n for n, _, _ in transform.METADATA_COLUMNS),
    ]


def test_delete_is_soft_and_tombstone_ignored(raw_batch: Any, encode: Any, provider: Any) -> None:
    key, created = encode(4, "c", 10, after=row(4))
    _, deleted = encode(4, "d", 20, before=row(4))
    _, tomb = encode(4, None, None)
    raw = raw_batch(
        [(TOPIC, 0, 0, key, created), (TOPIC, 0, 1, key, deleted), (TOPIC, 0, 2, key, tomb)]
    )
    classified = _classify(raw, provider)
    assert transform.count_by(classified, "d.status") == {"ok": 2, "tombstone": 1}
    assert transform.dead_letters(classified).count() == 0
    (r,) = _silver(classified).collect()
    assert (r["_op"], r["_is_deleted"], r["_lsn"]) == ("d", True, 20)
    assert r["amount_czk"] == Decimal("100.00")  # values from `before`


def test_undecodable_message_is_k01(raw_batch: Any, encode: Any, provider: Any) -> None:
    key, value = encode(5, "c", 10, after=row(5))
    raw = raw_batch([(TOPIC, 0, 0, key, value), (TOPIC, 0, 1, b"not-avro-key", b"not avro at all")])
    classified = _classify(raw, provider)
    letters = transform.dead_letters(classified).collect()
    assert [(r["failed_rule"], r["offset"]) for r in letters] == [("K01", 1)]
    assert transform.valid_events(classified).count() == 1


def test_missing_required_field_and_bad_op_are_k02(
    raw_batch: Any, encode: Any, provider: Any
) -> None:
    k6, no_lsn = encode(6, "c", None, after=row(6))
    k7, truncate = encode(7, "t", 30, after=row(7))
    raw = raw_batch([(TOPIC, 0, 0, k6, no_lsn), (TOPIC, 0, 1, k7, truncate)])
    letters = {r["offset"]: r for r in transform.dead_letters(_classify(raw, provider)).collect()}
    assert letters[0]["failed_rule"] == "K02" and "missing source.lsn" in letters[0]["failure"]
    assert letters[1]["failed_rule"] == "K02" and "unsupported op t" in letters[1]["failure"]


def test_unknown_topic_is_k02(raw_batch: Any, encode: Any, provider: Any) -> None:
    key, value = encode(8, "c", 10, after=row(8))
    raw = raw_batch([("e1bank.src.other", 0, 0, key, value)])
    (letter,) = transform.dead_letters(_classify(raw, provider)).collect()
    assert letter["failed_rule"] == "K02"
    assert "no silver_stream table" in letter["failure"]


def test_dlq_record_shape_and_stable_id(raw_batch: Any, encode: Any, provider: Any) -> None:
    raw = raw_batch([(TOPIC, 1, 42, b"bad-key", b"bad value")])
    letters = transform.dead_letters(_classify(raw, provider))
    first = transform.dlq_records(letters).collect()
    second = transform.dlq_records(letters).collect()
    doc = json.loads(first[0]["value"])
    assert set(doc) == {
        "dlq_id",
        "job_name",
        "failed_rule",
        "error_class",
        "error_message",
        "source_topic",
        "source_partition",
        "source_offset",
        "source_key",
        "source_value",
        "schema_id",
        "failed_at",
    }
    assert (
        doc["failed_rule"],
        doc["source_topic"],
        doc["source_partition"],
        doc["source_offset"],
    ) == (
        "K01",
        TOPIC,
        1,
        42,
    )
    assert doc["job_name"] == "cdc_to_silver"
    assert doc["source_value"]  # original bytes kept for replay
    assert json.loads(second[0]["value"])["dlq_id"] == doc["dlq_id"]
    assert bytes(first[0]["key"]).decode() == doc["dlq_id"]


def test_replay_twice_gives_same_silver(raw_batch: Any, encode: Any, provider: Any) -> None:
    rows = []
    for offset, (tid, op, lsn, bal) in enumerate(
        [(1, "c", 10, "10.00"), (1, "u", 20, "20.00"), (2, "c", 15, "5.00"), (2, "d", 25, "5.00")]
    ):
        key, value = encode(
            tid,
            op,
            lsn,
            after=None if op == "d" else row(tid, balance=bal),
            before=row(tid, balance=bal) if op == "d" else None,
        )
        rows.append((TOPIC, 0, offset, key, value))
    batch = _silver(_classify(raw_batch(rows), provider))
    cols = [TRANSACTION.key, "balance_czk", "_lsn", "_is_deleted"]
    once = reference_merge(None, batch)
    twice = reference_merge(once, batch)
    assert sorted(once.select(cols).collect()) == sorted(twice.select(cols).collect())
    # an older event replayed alone never rolls a row back
    key, old = encode(1, "u", 10, after=row(1, balance="10.00"))
    stale = _silver(_classify(raw_batch([(TOPIC, 0, 0, key, old)]), provider))
    after_stale = {r[TRANSACTION.key]: r for r in reference_merge(twice, stale).collect()}
    assert after_stale[1]["balance_czk"] == Decimal("20.00")
    assert after_stale[2]["_is_deleted"] is True


def test_silver_ddl_with_location() -> None:
    ddl = transform.silver_ddl(TRANSACTION, "silver_stream.transaction", "/tmp/x/transaction")
    assert ddl.startswith("CREATE TABLE IF NOT EXISTS silver_stream.transaction (")
    assert "`trans_id` bigint NOT NULL" in ddl and "`_lsn` bigint NOT NULL" in ddl
    assert ddl.endswith("USING DELTA LOCATION '/tmp/x/transaction'")
