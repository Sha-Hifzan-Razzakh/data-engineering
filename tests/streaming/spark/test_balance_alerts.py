"""balance_and_alerts on static batches with local Spark (no Kafka, no RabbitMQ)."""

from __future__ import annotations

import json
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import pytest

from streaming.spark.alert_config import (
    AlertConfig,
    JobSettings,
    alert_id,
    load_config,
    window_start,
)

pytestmark = pytest.mark.spark

TOPIC = "e1bank.events.account"
T0 = datetime(2026, 12, 12, 10, 5, tzinfo=UTC)
RATE = Decimal("0.1587")


def _uuid(n: int) -> str:
    return str(uuid.UUID(int=n))


Message = tuple[int, str | None, Any, datetime, str | None]


def opened(account: int) -> dict[str, Any]:
    return {
        "account_id": account,
        "district_id": 18,
        "owner_client_id": account * 10,
        "opened_date": "2021-01-01",
        "replay_date": "2021-01-01",
    }


def posted(
    trans_id: int, account: int, amount: str, balance: str, type_: str = "VYDAJ"
) -> dict[str, Any]:
    return {
        "trans_id": trans_id,
        "account_id": account,
        "trans_date": "2021-01-04",
        "type": type_,
        "k_symbol": None,
        "amount": amount,
        "balance_after": balance,
        "replay_date": "2021-01-04",
    }


def loan(loan_id: int, account: int, new_status: str) -> dict[str, Any]:
    return {
        "loan_id": loan_id,
        "account_id": account,
        "old_status": "C",
        "new_status": new_status,
        "replay_date": "2021-01-04",
    }


@pytest.fixture
def events_batch(spark: Any) -> Callable[[list[Message]], Any]:
    """Build a Kafka-shaped batch: (offset, eventType, payload, commit ts, event id)."""
    from pyspark.sql import types as T

    header = T.StructType(
        [T.StructField("key", T.StringType()), T.StructField("value", T.BinaryType())]
    )
    schema = T.StructType(
        [
            T.StructField("topic", T.StringType()),
            T.StructField("partition", T.IntegerType()),
            T.StructField("offset", T.LongType()),
            T.StructField("timestamp", T.TimestampType()),
            T.StructField("key", T.BinaryType()),
            T.StructField("value", T.BinaryType()),
            T.StructField("headers", T.ArrayType(header)),
        ]
    )

    def _make(messages: list[Message]) -> Any:
        rows = []
        for offset, event_type, payload, ts, event_id in messages:
            value = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
            headers = []
            if event_id is not None:
                headers.append(("id", bytearray(event_id.encode())))
            if event_type is not None:
                headers.append(("eventType", bytearray(event_type.encode())))
            headers.append(("eventVersion", bytearray(b"1")))
            account = payload.get("account_id") if isinstance(payload, dict) else None
            rows.append(
                (
                    TOPIC,
                    0,
                    offset,
                    ts,
                    bytearray(str(account).encode()) if account is not None else None,
                    bytearray(value),
                    headers,
                )
            )
        return spark.createDataFrame(rows, schema)

    return _make


def test_parse_valid_and_dead_letters(events_batch: Callable[[list[Message]], Any]) -> None:
    from streaming.spark import events

    batch = events_batch(
        [
            (0, "TransactionPosted", posted(1, 7, "100.00", "900.00"), T0, _uuid(1)),
            (1, "AccountOpened", opened(7), T0, _uuid(2)),
            (2, "LoanStatusChanged", loan(5, 7, "D"), T0, _uuid(3)),
            (3, "TransactionPosted", b"not json", T0, _uuid(4)),
            (4, "Mystery", {"account_id": 7}, T0, _uuid(5)),
            (5, "TransactionPosted", posted(2, 7, "100.00", "900.00"), T0, None),
            (6, "TransactionPosted", posted(3, 7, "abc", "900.00"), T0, _uuid(6)),
            (7, "AccountOpened", {"account_id": 8, "replay_date": "2021-01-01"}, T0, _uuid(7)),
        ]
    )
    parsed = events.parse(batch)
    rows = {r["offset"]: r for r in events.as_dicts(parsed)}
    assert [o for o, r in sorted(rows.items()) if r["status"] == "ok"] == [0, 1, 2]
    assert {o: rows[o]["failed_rule"] for o in (3, 4, 5, 6, 7)} == {
        3: "K01",
        4: "K01",
        5: "K01",
        6: "K02",
        7: "K02",
    }
    assert "amount" in rows[6]["failure"]
    assert rows[0]["amount_czk"] == Decimal("100.00") and rows[0]["kafka_ts"] == T0
    dlq = [json.loads(r["value"]) for r in events.as_dicts(events.dlq_records(events.dead(parsed)))]
    assert {d["source_offset"] for d in dlq} == {3, 4, 5, 6, 7}
    assert {d["job_name"] for d in dlq} == {"balance_and_alerts"}
    assert all(len(d["dlq_id"]) == 36 for d in dlq)


def test_rules_fire_from_config_thresholds(events_batch: Callable[[list[Message]], Any]) -> None:
    from streaming.spark import alert_eval, events

    config = load_config()
    batch = events_batch(
        [
            # 40,000 CZK ≈ 6,348 AED debit → LARGE_DEBIT; balance 2,000 CZK ≈ 317 AED → LOW_BALANCE
            (0, "TransactionPosted", posted(1, 7, "40000.00", "2000.00"), T0, _uuid(1)),
            # a large credit never fires LARGE_DEBIT
            (1, "TransactionPosted", posted(2, 8, "40000.00", "90000.00", "PRIJEM"), T0, _uuid(2)),
            (2, "TransactionPosted", posted(3, 9, "10.00", "-50.00"), T0, _uuid(3)),
            (3, "LoanStatusChanged", loan(5, 9, "D"), T0, _uuid(4)),
            (4, "LoanStatusChanged", loan(6, 8, "B"), T0, _uuid(5)),
        ]
    )
    valid = events.valid(events.parse(batch))
    hits = alert_eval.stateless_hits(valid, config, RATE)
    assert hits is not None
    fired = sorted((h["rule"], h["account_id"]) for h in events.as_dicts(hits))
    assert fired == [
        ("LARGE_DEBIT", 7),
        ("LOAN_IN_DEBT", 9),
        ("LOW_BALANCE", 7),
        ("NEGATIVE_BALANCE", 9),
    ]

    # Raising the threshold in config (not code) silences the rule.
    large = config.by_id["LARGE_DEBIT"]
    stricter = AlertConfig(
        rules=tuple(
            replace(r, params={**r.params, "threshold_aed": 10_000}) if r is large else r
            for r in config.rules
        )
    )
    hits = alert_eval.stateless_hits(valid, stricter, RATE)
    assert hits is not None
    assert "LARGE_DEBIT" not in {h["rule"] for h in events.as_dicts(hits)}


def test_latest_balance_per_account_breaks_ties_by_trans_id(
    events_batch: Callable[[list[Message]], Any],
) -> None:
    from streaming.spark import alert_eval, events

    batch = events_batch(
        [
            (0, "TransactionPosted", posted(10, 7, "1.00", "100.00"), T0, _uuid(1)),
            (1, "TransactionPosted", posted(12, 7, "1.00", "300.00"), T0, _uuid(2)),
            (2, "TransactionPosted", posted(11, 7, "1.00", "200.00"), T0, _uuid(3)),
            (
                3,
                "TransactionPosted",
                posted(9, 8, "1.00", "50.00"),
                T0 + timedelta(seconds=1),
                _uuid(4),
            ),
            (4, "TransactionPosted", posted(20, 8, "1.00", "40.00"), T0, _uuid(5)),
        ]
    )
    rows = events.as_dicts(alert_eval.latest_balances(events.valid(events.parse(batch)), RATE))
    got = {r["account_id"]: (r["last_trans_id"], r["balance_czk"]) for r in rows}
    assert got == {7: (12, Decimal("300.00")), 8: (9, Decimal("50.00"))}


@contextmanager
def _channels(sent: list[str]) -> Iterator[Any]:
    class Channel:
        def basic_publish(
            self, exchange: str, routing_key: str, body: bytes, properties: Any, mandatory: bool
        ) -> None:
            sent.append(json.loads(body)["alert_id"])

    yield Channel()


@pytest.mark.db
def test_process_batch_end_to_end_and_replay_is_a_no_op(
    pg_dsn: str, events_batch: Callable[[list[Message]], Any]
) -> None:
    import psycopg

    from streaming.spark import balance_and_alerts, pg_sink

    config = load_config()
    settings = JobSettings(dsn=pg_dsn)
    with psycopg.connect(pg_dsn) as conn:
        pg_sink.ensure_tables(conn)

    letters: list[int] = []

    def dlq_writer(df: Any, _settings: JobSettings) -> int:
        n = int(df.count())
        letters.append(n)
        return n

    sent: list[str] = []

    def channel_factory(_url: str) -> Any:
        return _channels(sent)

    # Account 7's transactions arrive before its AccountOpened (late-arriving dimension).
    first = events_batch(
        [
            (0, "TransactionPosted", posted(1, 7, "40000.00", "60000.00"), T0, _uuid(1)),
            (
                1,
                "TransactionPosted",
                posted(2, 7, "35000.00", "25000.00"),
                T0 + timedelta(minutes=10),
                _uuid(2),
            ),
            (2, "TransactionPosted", b"{broken", T0, _uuid(3)),
        ]
    )
    run = balance_and_alerts.process_batch(
        first, 0, settings, config, dlq_writer=dlq_writer, channel_factory=channel_factory, now=T0
    )
    assert (run.read, run.dead_letters, run.events) == (3, 1, 2)
    assert run.inferred == [7] and run.rate_source == "fallback"
    assert run.new_alerts == 1 and run.alert_events_added == 2 and run.published == 1
    expected = alert_id("LARGE_DEBIT", 7, window_start(T0, 60))
    assert sent == [expected]

    # Same batch again (Spark retry): nothing new, nothing re-sent.
    again = balance_and_alerts.process_batch(
        first, 0, settings, config, dlq_writer=dlq_writer, channel_factory=channel_factory, now=T0
    )
    assert (again.new_alerts, again.alert_events_added, again.published, again.inferred) == (
        0,
        0,
        0,
        [],
    )
    assert sent == [expected]

    # AccountOpened arrives: the inferred row is completed in place.
    second = events_batch([(3, "AccountOpened", opened(7), T0 + timedelta(minutes=30), _uuid(4))])
    balance_and_alerts.process_batch(
        second,
        1,
        settings,
        config,
        dlq_writer=dlq_writer,
        channel_factory=channel_factory,
        now=T0 + timedelta(hours=30),
    )
    with psycopg.connect(pg_dsn) as conn:
        ref = conn.execute(
            "SELECT is_inferred, district_id, owner_client_id FROM gold.account_ref"
            " WHERE account_id = 7"
        ).fetchone()
        balance = conn.execute(
            "SELECT balance_czk, last_trans_id FROM gold.account_balance_live WHERE account_id = 7"
        ).fetchone()
        alert = conn.execute(
            "SELECT occurrences, delivery_status FROM gold.alert WHERE alert_id = %s", (expected,)
        ).fetchone()
        latency = conn.execute("SELECT count(*) FROM gold.stream_latency").fetchone()
        assert pg_sink.unresolved_inferred(conn, 24, now=T0 + timedelta(hours=30)) == []
    assert ref == (False, 18, 70)
    assert balance == (Decimal("25000.00"), 2)
    assert alert == (2, "sent")
    assert latency == (3,)


@pytest.mark.db
def test_publish_disabled_keeps_alerts_pending(
    pg_dsn: str, events_batch: Callable[[list[Message]], Any]
) -> None:
    import psycopg

    from streaming.spark import balance_and_alerts, pg_sink

    settings = JobSettings(dsn=pg_dsn, publish=False)
    with psycopg.connect(pg_dsn) as conn:
        pg_sink.ensure_tables(conn)

    def no_channel(_url: str) -> Any:
        raise AssertionError("RabbitMQ must not be opened when publish is off")

    batch = events_batch([(0, "LoanStatusChanged", loan(5, 9, "D"), T0, _uuid(1))])
    run = balance_and_alerts.process_batch(
        batch,
        0,
        settings,
        load_config(),
        dlq_writer=lambda df, s: int(df.count()),
        channel_factory=no_channel,
        now=T0,
    )
    assert run.new_alerts == 1 and run.published == 0
    with psycopg.connect(pg_dsn) as conn:
        assert [a["rule"] for a in pg_sink.pending_alerts(conn)] == ["LOAN_IN_DEBT"]
