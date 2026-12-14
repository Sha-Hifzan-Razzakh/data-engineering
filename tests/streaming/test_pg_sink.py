"""Gold sink writes for balance_and_alerts, against a real Postgres (no Spark)."""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any

import psycopg
import pytest

from streaming.spark import pg_sink
from streaming.spark.alert_config import alert_id, load_config, window_start

pytestmark = pytest.mark.db

T0 = datetime(2026, 12, 12, 10, 5, tzinfo=UTC)


@pytest.fixture
def conn(pg_dsn: str) -> Iterator[psycopg.Connection[Any]]:
    with psycopg.connect(pg_dsn, autocommit=True) as c:
        pg_sink.ensure_tables(c)
        yield c


def _ev() -> str:
    return str(uuid.uuid4())


def _balance(account: int, trans_id: int, balance: str, ts: datetime) -> dict[str, Any]:
    return {
        "account_id": account,
        "balance_czk": Decimal(balance),
        "balance_aed": (Decimal(balance) * Decimal("0.1587")).quantize(Decimal("0.01")),
        "last_trans_id": trans_id,
        "last_trans_date": date(2021, 1, 1),
        "last_event_id": _ev(),
        "last_event_ts": ts,
    }


def test_ensure_tables_is_idempotent(conn: psycopg.Connection[Any]) -> None:
    pg_sink.ensure_tables(conn)
    pg_sink.ensure_tables(conn)
    names = {
        r[0]
        for r in conn.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = 'gold'"
        ).fetchall()
    }
    assert {
        "account_ref",
        "account_balance_live",
        "alert",
        "alert_event",
        "account_debit_event",
        "stream_latency",
    } <= names


def test_rate_falls_back_when_fx_table_is_missing_and_uses_it_when_present(
    conn: psycopg.Connection[Any],
) -> None:
    assert pg_sink.czk_to_aed(conn, Decimal("0.15")) == (Decimal("0.15"), "fallback")
    conn.execute("CREATE SCHEMA silver")
    conn.execute(
        "CREATE TABLE silver.fx_rate_daily"
        " (currency char(3), rate_date date, aed_per_unit numeric(18,8))"
    )
    conn.execute(
        "INSERT INTO silver.fx_rate_daily VALUES ('CZK', '2026-12-10', 0.16),"
        " ('CZK', '2026-12-11', 0.161), ('USD', '2026-12-11', 3.6725)"
    )
    rate, source = pg_sink.czk_to_aed(conn, Decimal("0.15"))
    assert (rate, source) == (Decimal("0.16100000"), "fx_rate_daily")


def test_event_before_account_opened_creates_inferred_ref_then_resolves(
    conn: psycopg.Connection[Any],
) -> None:
    assert pg_sink.infer_missing_refs(conn, [7, 7, 8], now=T0) == [7, 8]
    assert pg_sink.infer_missing_refs(conn, [7], now=T0) == []  # idempotent
    pg_sink.upsert_account_refs(
        conn,
        [
            {
                "account_id": 7,
                "district_id": 18,
                "owner_client_id": 9,
                "opened_date": date(2021, 1, 1),
            }
        ],
    )
    rows = dict(conn.execute("SELECT account_id, is_inferred FROM gold.account_ref").fetchall())
    assert rows == {7: False, 8: True}
    later = T0 + timedelta(hours=25)
    assert pg_sink.unresolved_inferred(conn, 24, now=later) == [8]
    assert pg_sink.unresolved_inferred(conn, 24, now=T0 + timedelta(hours=1)) == []


def test_older_balance_event_never_overwrites_newer(conn: psycopg.Connection[Any]) -> None:
    pg_sink.upsert_balances(conn, [_balance(7, 100, "500.00", T0)])
    pg_sink.upsert_balances(conn, [_balance(7, 101, "650.00", T0)])  # same commit, later trans
    pg_sink.upsert_balances(conn, [_balance(7, 99, "1.00", T0)])  # late, older
    pg_sink.upsert_balances(conn, [_balance(7, 50, "2.00", T0 - timedelta(minutes=5))])
    row = conn.execute(
        "SELECT balance_czk, last_trans_id FROM gold.account_balance_live WHERE account_id = 7"
    ).fetchone()
    assert row == (Decimal("650.00"), 101)


def _hit(rule: str, ts: datetime, trans_id: int, event_id: str | None = None) -> pg_sink.Hit:
    return pg_sink.Hit(
        rule=rule,
        account_id=7,
        event_id=event_id or _ev(),
        event_ts=ts,
        trans_id=trans_id,
        amount_aed=Decimal("6000.00"),
        balance_aed=Decimal("100.00"),
        threshold_aed=Decimal("5000.00"),
    )


def test_three_large_debits_in_an_hour_make_one_alert_with_occurrences_3(
    conn: psycopg.Connection[Any],
) -> None:
    config = load_config()
    hits = [_hit("LARGE_DEBIT", T0 + timedelta(minutes=m), 100 + m) for m in (0, 10, 20)]
    first = pg_sink.record_hits(conn, hits, config)
    assert len(first.new_alert_ids) == 1 and first.new_events == 3
    replay = pg_sink.record_hits(conn, hits, config)  # a retried batch / offset reset
    assert replay.new_alert_ids == () and replay.new_events == 0
    row = conn.execute(
        "SELECT alert_id, occurrences, first_trans_id, first_event_ts, last_event_ts,"
        " delivery_status FROM gold.alert"
    ).fetchall()
    assert len(row) == 1
    aid, occurrences, first_trans, first_ts, last_ts, status = row[0]
    assert aid.strip() == alert_id("LARGE_DEBIT", 7, window_start(T0, 60))
    assert (occurrences, first_trans, status) == (3, 100, "pending")
    assert first_ts == T0 and last_ts == T0 + timedelta(minutes=20)


def test_next_window_and_other_rule_make_separate_alerts(conn: psycopg.Connection[Any]) -> None:
    config = load_config()
    pg_sink.record_hits(
        conn,
        [
            _hit("LARGE_DEBIT", T0, 1),
            _hit("LARGE_DEBIT", T0 + timedelta(hours=1), 2),
            _hit("LOW_BALANCE", T0, 1),
        ],
        config,
    )
    assert conn.execute("SELECT count(*) FROM gold.alert").fetchone() == (3,)


def test_debit_burst_fires_once_the_day_reaches_min_debits(conn: psycopg.Connection[Any]) -> None:
    config = load_config()
    rule = config.enabled("DEBIT_BURST")
    assert rule is not None
    min_debits = int(rule.params["min_debits"])

    def debit(trans_id: int) -> dict[str, Any]:
        return {
            "trans_id": trans_id,
            "account_id": 7,
            "trans_date": date(2021, 1, 4),
            "event_id": _ev(),
            "event_ts": T0,
            "amount_aed": Decimal("10.00"),
        }

    days = pg_sink.record_debits(conn, [debit(i) for i in range(1, min_debits)])
    assert pg_sink.burst_hits(conn, rule, days) == []
    days = pg_sink.record_debits(conn, [debit(min_debits)])  # crosses the threshold
    hits = pg_sink.burst_hits(conn, rule, days)
    assert len(hits) == min_debits and {h.rule for h in hits} == {"DEBIT_BURST"}
    recorded = pg_sink.record_hits(conn, hits, config)
    assert len(recorded.new_alert_ids) == 1
    assert conn.execute("SELECT occurrences FROM gold.alert").fetchone() == (min_debits,)


def test_pending_alerts_mark_sent_delivered_and_dead_lettered(
    conn: psycopg.Connection[Any],
) -> None:
    config = load_config()
    pg_sink.record_hits(conn, [_hit("LARGE_DEBIT", T0, 1), _hit("LOW_BALANCE", T0, 1)], config)
    pending = pg_sink.pending_alerts(conn)
    assert len(pending) == 2 and all(len(p["alert_id"]) == 64 for p in pending)
    first, second = (p["alert_id"] for p in pending)
    assert pg_sink.mark_sent(conn, [first]) == 1
    assert pg_sink.mark_sent(conn, [first]) == 0
    assert [p["alert_id"] for p in pg_sink.pending_alerts(conn)] == [second]
    assert pg_sink.mark_delivered(conn, first) is True
    assert pg_sink.mark_delivered(conn, first) is False  # duplicate ack
    assert pg_sink.mark_dead_lettered(conn, second) is True
    statuses = dict(conn.execute("SELECT alert_id, delivery_status FROM gold.alert").fetchall())
    assert statuses[first] == "sent" and statuses[second] == "dead_lettered"


def test_latency_first_measurement_wins_and_old_rows_are_pruned(
    conn: psycopg.Connection[Any],
) -> None:
    ev = _ev()
    pg_sink.record_latency(
        conn,
        [{"event_ref": ev, "commit_ts": T0, "kafka_ts": T0}],
        sink_ts=T0 + timedelta(seconds=2),
    )
    pg_sink.record_latency(
        conn,
        [{"event_ref": ev, "commit_ts": T0, "kafka_ts": T0}],
        sink_ts=T0 + timedelta(seconds=9),
    )
    assert conn.execute("SELECT latency_ms FROM gold.stream_latency").fetchone() == (2000,)
    pg_sink.record_latency(conn, [], sink_ts=T0 + timedelta(days=8))
    assert conn.execute("SELECT count(*) FROM gold.stream_latency").fetchone() == (0,)
