"""End-to-end check of ``cdc_to_silver`` against the running stream stack (stream workflow).

Run after ``python -m streaming.cdc_smoke`` (which migrates, replays the Berka fixture
through Postgres and registers the connectors). Steps:

1. wait until Debezium has gone quiet on every change topic;
2. run the job with ``availableNow``: every ``src`` row appears once in ``silver_stream``
   and every account's balance equals ``src.account.current_balance`` (newest LSN wins);
3. run again from the earliest offsets under a new checkpoint (an offset reset): nothing
   is inserted or updated;
4. delete one transaction in Postgres and publish a malformed message, then continue the
   first checkpoint: the deleted row is soft-deleted, the bad message lands in
   ``e1bank.dlq`` as K01 with its source offset, and the job finishes normally.

    python -m streaming.spark.cdc_e2e
"""

from __future__ import annotations

import dataclasses
import json
import logging
import os
import tempfile
import time
import uuid
from decimal import Decimal
from typing import Any

import psycopg

from streaming.spark import cdc_to_silver
from streaming.spark.config import ACCOUNT, DLQ_TOPIC, LOAN, TRANSACTION, JobSettings

log = logging.getLogger("streaming.spark.cdc_e2e")

DSN = os.environ.get("E1BANK_DSN", "postgresql://e1bank:e1bank@localhost:5432/e1bank")


def _end_offsets(bootstrap: str, topics: list[str]) -> dict[tuple[str, int], int]:
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": f"e2e-{uuid.uuid4()}"})
    try:
        out: dict[tuple[str, int], int] = {}
        for topic in topics:
            meta = consumer.list_topics(topic, timeout=30)
            for p in meta.topics[topic].partitions:
                out[(topic, p)] = consumer.get_watermark_offsets(
                    TopicPartition(topic, p), timeout=30
                )[1]
        return out
    finally:
        consumer.close()


def wait_quiet(
    bootstrap: str, topics: list[str], quiet_s: float = 20.0, timeout_s: float = 300.0
) -> None:
    """Wait until no change topic has grown for ``quiet_s`` seconds."""
    deadline = time.monotonic() + timeout_s
    last = _end_offsets(bootstrap, topics)
    stable_since = time.monotonic()
    while time.monotonic() < deadline:
        time.sleep(5)
        now = _end_offsets(bootstrap, topics)
        if now != last:
            last, stable_since = now, time.monotonic()
        elif time.monotonic() - stable_since >= quiet_s:
            log.info("topics quiet: %s", {f"{t}/{p}": o for (t, p), o in sorted(now.items())})
            return
    raise AssertionError(f"change topics still growing after {timeout_s:.0f}s")


def run_once(spark: Any, settings: JobSettings) -> None:
    query = cdc_to_silver.start(spark, settings, available_now=True)
    query.awaitTermination()
    if query.exception() is not None:
        raise AssertionError(f"job failed: {query.exception()}")


def snapshot(spark: Any, settings: JobSettings) -> dict[str, list[tuple[Any, ...]]]:
    out: dict[str, list[tuple[Any, ...]]] = {}
    for spec in settings.tables:
        cols = f"`{spec.key}`, _lsn, _is_deleted, _ingested_at"
        rows = spark.sql(f"SELECT {cols} FROM {settings.table_ident(spec)}").collect()
        out[spec.table] = sorted(tuple(r) for r in rows)
    return out


def check_counts_and_balances(spark: Any, settings: JobSettings) -> None:
    with psycopg.connect(DSN) as conn:
        expected = {
            spec.table: int(conn.execute(f"SELECT count(*) FROM src.{spec.table}").fetchone()[0])  # type: ignore[index]
            for spec in (TRANSACTION, ACCOUNT, LOAN)
        }
        balances = {
            int(r[0]): Decimal(r[1])
            for r in conn.execute("SELECT account_id, current_balance FROM src.account").fetchall()
        }
        statuses = {
            int(r[0]): str(r[1])
            for r in conn.execute("SELECT loan_id, status FROM src.loan").fetchall()
        }
    for spec in settings.tables:
        got = spark.sql(
            f"SELECT count(*) FROM {settings.table_ident(spec)} WHERE NOT _is_deleted"
        ).first()[0]
        assert got == expected[spec.table], (
            f"{spec.table}: silver {got} != src {expected[spec.table]}"
        )
    silver_bal = {
        int(r[0]): Decimal(r[1])
        for r in spark.sql(
            f"SELECT account_id, current_balance_czk FROM {settings.table_ident(ACCOUNT)}"
        ).collect()
    }
    assert silver_bal == balances, "account balances differ from src (newest LSN must win)"
    silver_status = {
        int(r[0]): str(r[1])
        for r in spark.sql(
            f"SELECT loan_id, status_code FROM {settings.table_ident(LOAN)}"
        ).collect()
    }
    assert silver_status == statuses, "loan statuses differ from src"
    log.info("counts and balances match src: %s", expected)


def delete_one_transaction() -> int:
    with psycopg.connect(DSN, autocommit=True) as conn:
        row = conn.execute("SELECT max(trans_id) FROM src.transaction").fetchone()
        assert row is not None and row[0] is not None
        trans_id = int(row[0])
        conn.execute("DELETE FROM src.transaction WHERE trans_id = %s", (trans_id,))
    return trans_id


def publish_malformed(bootstrap: str) -> tuple[int, int]:
    """Send bytes that are not Confluent-framed Avro; returns (partition, offset)."""
    from confluent_kafka import Producer

    delivered: list[tuple[int, int]] = []

    def _ack(err: Any, msg: Any) -> None:
        if err is None:
            delivered.append((msg.partition(), msg.offset()))

    producer = Producer({"bootstrap.servers": bootstrap})
    producer.produce(
        TRANSACTION.topic, key=b"not-avro-key", value=b"not avro at all", on_delivery=_ack
    )
    producer.flush(30)
    assert delivered, "malformed message not delivered"
    return delivered[0]


def find_dead_letter(bootstrap: str, partition: int, offset: int) -> dict[str, Any]:
    from confluent_kafka import Consumer

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"e2e-dlq-{uuid.uuid4()}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([DLQ_TOPIC])
    deadline = time.monotonic() + 60
    try:
        while time.monotonic() < deadline:
            msg = consumer.poll(1.0)
            value = msg.value() if msg is not None and not msg.error() else None
            if value is None:
                continue
            doc = json.loads(value)
            if (
                doc.get("source_topic") == TRANSACTION.topic
                and doc.get("source_partition") == partition
                and doc.get("source_offset") == offset
            ):
                return dict(doc)
    finally:
        consumer.close()
    raise AssertionError(f"no dead letter for {TRANSACTION.topic}/{partition}/{offset}")


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    root = tempfile.mkdtemp(prefix="cdc-e2e-")
    base = dataclasses.replace(
        JobSettings.from_env(), checkpoint_root=f"{root}/checkpoints", table_root=f"{root}/tables"
    )
    topics = [spec.topic for spec in base.tables]
    wait_quiet(base.bootstrap, topics)
    spark = cdc_to_silver.build_session(shuffle_partitions=2)

    run_once(spark, base)
    check_counts_and_balances(spark, base)
    before = snapshot(spark, base)

    reset = dataclasses.replace(base, checkpoint_version="v1-reset")
    run_once(spark, reset)
    after = snapshot(spark, base)
    assert after == before, "replaying from the earliest offsets changed silver_stream"
    log.info("offset reset replay changed nothing")

    deleted = delete_one_transaction()
    partition, offset = publish_malformed(base.bootstrap)
    wait_quiet(base.bootstrap, topics, quiet_s=15)
    run_once(spark, base)
    row = spark.sql(
        f"SELECT _is_deleted, _op FROM {base.table_ident(TRANSACTION)} WHERE trans_id = {deleted}"
    ).first()
    assert row is not None and row[0] is True and row[1] == "d", (
        f"trans {deleted} not soft-deleted: {row}"
    )
    letter = find_dead_letter(base.bootstrap, partition, offset)
    assert letter["failed_rule"] == "K01", letter
    assert letter["source_value"], "dead letter lost the original bytes"
    check_counts_and_balances(spark, base)
    log.info(
        "delete soft-applied for %s; malformed message dead-lettered as %s",
        deleted,
        letter["dlq_id"],
    )
    log.info("cdc_to_silver end-to-end check passed")
    spark.stop()
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
