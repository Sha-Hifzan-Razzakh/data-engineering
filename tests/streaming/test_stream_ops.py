"""Stream operations: consumer lag, reconciliation, latency (L01), gap recording, scheduler."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from streaming.coinbase.sequence import Gap
from streaming.coinbase.sink import MemorySink
from streaming.ops import consumer_lag, latency, reconcile, scheduler
from streaming.ops.gaps import GapRecordingSink, gap_rows

T0 = datetime(2026, 12, 11, 9, 30, tzinfo=UTC)
TOPIC = "market.coinbase.trades"


# -- consumer lag ----------------------------------------------------------------------------


def write_batch(root: Path, batch_id: int, offsets: dict[str, int], commit: bool) -> None:
    (root / "offsets").mkdir(parents=True, exist_ok=True)
    (root / "commits").mkdir(parents=True, exist_ok=True)
    meta = {"batchWatermarkMs": 0, "batchTimestampMs": 1, "conf": {}}
    (root / "offsets" / str(batch_id)).write_text(
        "v1\n" + json.dumps(meta) + "\n" + json.dumps({TOPIC: offsets}) + "\n"
    )
    if commit:
        (root / "commits" / str(batch_id)).write_text('v1\n{"nextBatchWatermarkMs":0}\n')


def test_checkpoint_offsets_use_the_latest_committed_batch(tmp_path: Path) -> None:
    assert consumer_lag.checkpoint_offsets(tmp_path / "none") == {}
    write_batch(tmp_path, 0, {"0": 5, "1": 3}, commit=True)
    write_batch(tmp_path, 1, {"0": 9, "1": 7, "2": 2}, commit=True)
    write_batch(tmp_path, 2, {"0": 20, "1": 20, "2": 20}, commit=False)  # in flight
    (tmp_path / "offsets" / ".2.crc").write_text("")
    assert consumer_lag.checkpoint_offsets(tmp_path) == {
        (TOPIC, 0): 9,
        (TOPIC, 1): 7,
        (TOPIC, 2): 2,
    }


def test_parse_offsets_skips_sources_without_offsets() -> None:
    text = 'v1\n{"batchWatermarkMs":0}\n-\n{"t":{"0":4}}\n'
    assert consumer_lag.parse_offsets_file(text) == {("t", 0): 4}


def test_compute_lag_counts_unread_partitions_from_their_start() -> None:
    samples = consumer_lag.compute_lag(
        "price_minute", TOPIC, {(TOPIC, 0): 9, (TOPIC, 1): 7}, {0: (0, 12), 1: (0, 7), 2: (3, 8)}
    )
    assert [(s.partition, s.processed_offset, s.end_offset, s.lag) for s in samples] == [
        (0, 9, 12, 3),
        (1, 7, 7, 0),
        (2, 3, 8, 5),
    ]


def test_job_checkpoint_dirs_follow_the_job_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("E1_CHECKPOINT_ROOT", "/ck/")
    monkeypatch.setenv("E1_PRICE_CHECKPOINT_VERSION", "v2")
    assert consumer_lag.JOBS["price_minute"].checkpoint_dir() == "/ck/price_minute/v2"
    monkeypatch.delenv("E1_ALERTS_CHECKPOINT_VERSION", raising=False)
    assert consumer_lag.JOBS["balance_and_alerts"].checkpoint_dir() == "/ck/balance_and_alerts/v1"


# -- reconciliation --------------------------------------------------------------------------


def row(batch: int, part: int, start: int, end: int, **kw: Any) -> reconcile.LedgerRow:
    n = end - start
    base: dict[str, Any] = {
        "applied": n,
        "late": 0,
        "duplicate": 0,
        "dead": 0,
        "balanced": True,
        "messages_in": n,
    }
    base.update(kw)
    return reconcile.LedgerRow(
        batch,
        TOPIC,
        part,
        start,
        end,
        base["messages_in"],
        base["applied"],
        base["late"],
        base["duplicate"],
        base["dead"],
        base["balanced"],
    )


def test_ledger_contiguous_and_balanced() -> None:
    reports = reconcile.check_ledger(
        [row(1, 0, 10, 20, applied=8, late=1, dead=1), row(0, 0, 0, 10), row(0, 1, 0, 4)]
    )
    rep = reports[(TOPIC, 0)]
    assert (rep.first_offset, rep.last_offset, rep.batches, rep.messages_in) == (0, 20, 2, 20)
    assert (rep.applied, rep.late, rep.dead) == (18, 1, 1)
    assert not rep.mismatch and not reports[(TOPIC, 1)].mismatch


def test_ledger_flags_gaps_unbalanced_batches_and_reports_overlaps() -> None:
    reports = reconcile.check_ledger(
        [
            row(0, 0, 0, 10),
            row(1, 0, 12, 20),  # offsets 10-11 never read
            row(2, 0, 15, 25),  # 15-19 read twice (retry / reset)
            row(3, 0, 25, 30, applied=4),  # one message unaccounted for
        ]
    )
    rep = reports[(TOPIC, 0)]
    assert rep.gaps == [(10, 12)]
    assert rep.overlaps == [(15, 20)]
    assert rep.unbalanced == [3]
    assert rep.mismatch


def test_overlap_alone_is_not_a_mismatch_but_falling_behind_is() -> None:
    reports = reconcile.check_ledger([row(0, 0, 0, 10), row(1, 0, 0, 10)])
    assert reports[(TOPIC, 0)].overlaps == [(0, 10)] and not reports[(TOPIC, 0)].mismatch
    reconcile.apply_checkpoint(reports, {(TOPIC, 0): 14, (TOPIC, 9): 3})
    assert reports[(TOPIC, 0)].behind_by == 4 and reports[(TOPIC, 0)].mismatch


@pytest.mark.db
def test_reconcile_against_the_sink_tables(pg_dsn: str) -> None:
    import psycopg

    from streaming.ops.ddl import ensure_tables

    with psycopg.connect(pg_dsn) as conn:
        ensure_tables(conn)
        conn.execute(
            """INSERT INTO ctl.stream_reconciliation VALUES
               ('price_minute', 0, %s, 0, 0, 3, 3, 2, 1, 0, 0, true),
               ('price_minute', 1, %s, 0, 3, 5, 2, 1, 0, 1, 0, true)""",
            (TOPIC, TOPIC),
        )
        conn.execute(
            """INSERT INTO gold.price_trade_seen VALUES
               ('BTC-USD', '1', %s, 1, 1, 0, 0, now()), ('BTC-USD', '2', %s, 1, 1, 0, 1, now()),
               ('BTC-USD', '4', %s, 1, 1, 0, 3, now())""",
            (T0, T0, T0),
        )
        conn.execute(
            """INSERT INTO gold.late_price_event VALUES
               ('BTC-USD', '3', %s, %s, 200, 1, 1, %s, 0, 2)""",
            (T0, T0, T0),
        )
    reports = reconcile.reconcile(pg_dsn, "price_minute")
    rep = reports[(TOPIC, 0)]
    assert (rep.sink_applied, rep.applied, rep.sink_late, rep.late) == (3, 3, 1, 1)
    assert not rep.mismatch
    assert reconcile.main(["--dsn", pg_dsn]) == 0

    with psycopg.connect(pg_dsn) as conn:  # a late event the ledger doesn't know about
        conn.execute(
            """INSERT INTO gold.late_price_event VALUES
               ('BTC-USD', '9', %s, %s, 200, 1, 1, %s, 0, 9)""",
            (T0, T0, T0),
        )
    assert reconcile.main(["--dsn", pg_dsn]) == 1


@pytest.mark.db
def test_reconcile_on_a_fresh_database_says_run_the_jobs_first(
    pg_dsn: str, caplog: pytest.LogCaptureFixture
) -> None:
    """No stream tables yet: they are created, and an empty ledger exits 2 with a hint."""
    with caplog.at_level("WARNING", logger="streaming.ops.reconcile"):
        assert reconcile.main(["--dsn", pg_dsn]) == 2
    assert "run the stream jobs first" in caplog.text
    assert reconcile.reconcile(pg_dsn, "balance_and_alerts") == {}


# -- latency (L01) ---------------------------------------------------------------------------


def test_sustained_needs_every_one_of_the_last_five_minutes_over_target() -> None:
    now = T0 + timedelta(minutes=10, seconds=20)
    minutes = [T0 + timedelta(minutes=m) for m in range(5, 10)]
    assert latency.is_sustained({m: 12_000 for m in minutes}, now)
    assert not latency.is_sustained({m: 12_000 for m in minutes[1:]}, now)  # a quiet minute
    slow_but_one = {m: 12_000 for m in minutes} | {minutes[2]: 9_000}
    assert not latency.is_sustained(slow_but_one, now)
    # the current, still-open minute doesn't count
    assert not latency.is_sustained(
        {m: 12_000 for m in [*minutes[1:], T0 + timedelta(minutes=10)]}, now
    )


@pytest.mark.db
def test_latency_check_records_percentiles_and_l01(pg_dsn: str) -> None:
    import psycopg

    from streaming.ops.ddl import ensure_tables

    now = T0 + timedelta(minutes=10, seconds=30)
    with psycopg.connect(pg_dsn) as conn:
        ensure_tables(conn)
        rows = []
        for minute in range(5, 11):
            for i in range(20):
                sink = T0 + timedelta(minutes=minute, seconds=i)
                ms = 15_000 if i >= 10 else 500  # p95 per minute is 15 s
                rows.append(("price_minute", f"BTC-USD:{minute}-{i}", sink, sink, sink, ms))
        with conn.cursor() as cur:
            cur.executemany("INSERT INTO gold.stream_latency VALUES (%s,%s,%s,%s,%s,%s)", rows)
        result = latency.check(conn, "price_minute", now=now)
        quiet = latency.check(conn, "balance_and_alerts", now=now)
        recorded = conn.execute(
            "SELECT stream, events, p95_ms, breached, sustained FROM ctl.stream_latency_check"
            " ORDER BY stream"
        ).fetchall()
    assert result.events == 100 and result.p95_ms == 15_000 and result.p50_ms is not None
    assert result.breached and result.sustained
    assert quiet.events == 0 and quiet.p95_ms is None and not quiet.breached
    assert recorded == [
        ("balance_and_alerts", 0, None, False, False),
        ("price_minute", 100, 15_000, True, True),
    ]


@pytest.mark.db
def test_latency_on_a_fresh_database_creates_its_tables(
    pg_dsn: str, caplog: pytest.LogCaptureFixture
) -> None:
    import psycopg

    with caplog.at_level("INFO", logger="streaming.ops.latency"):
        assert latency.main(["--dsn", pg_dsn, "--stream", "price_minute"]) == 0
    assert "run the stream jobs first" in caplog.text
    with psycopg.connect(pg_dsn) as conn:
        quiet = latency.check(conn, "balance_and_alerts", record=False)
        recorded = conn.execute(
            "SELECT stream, events, breached FROM ctl.stream_latency_check"
        ).fetchall()
    assert quiet.events == 0 and quiet.p95_ms is None
    assert recorded == [("price_minute", 0, False)]


# -- sequence gaps ---------------------------------------------------------------------------


def gap(expected: int, received: int, conn_id: str = "c1") -> Gap:
    return Gap(conn_id, expected, received, T0)


def test_gap_sink_forwards_everything_and_queues_gaps_until_written() -> None:
    inner = MemorySink()
    failures: list[str] = []

    def broken(_dsn: str) -> Any:
        import psycopg

        failures.append("x")
        raise psycopg.OperationalError("database is down")

    sink = GapRecordingSink(inner, "postgresql://nowhere/db", connect=broken)
    sink.gap(gap(5, 8))
    sink.poll()  # write fails: the gap stays queued, the feed goes on
    assert inner.gaps == [gap(5, 8)] and sink.pending == [gap(5, 8)]
    assert sink.write_failures == 1 and failures == ["x"]
    assert sink.flush(1.0) == 0 and inner.flushed == 1
    assert gap_rows([gap(5, 8)]) == [("c1", 5, 8, 3, T0)]


@pytest.mark.db
def test_gap_sink_records_gaps_once(pg_dsn: str) -> None:
    import psycopg

    sink = GapRecordingSink(MemorySink(), pg_dsn)
    sink.poll()  # nothing queued: no connection needed
    sink.gap(gap(5, 8))
    sink.gap(gap(20, 21, "c2"))
    sink.poll()
    sink.gap(gap(5, 8))  # the same gap reported again is stored once
    sink.flush(1.0)
    with psycopg.connect(pg_dsn) as conn:
        rows = conn.execute(
            "SELECT connection_id, expected, received, missing FROM ctl.coinbase_sequence_gap"
            " ORDER BY connection_id"
        ).fetchall()
    assert rows == [("c1", 5, 8, 3), ("c2", 20, 21, 1)]
    assert sink.pending == [] and sink.recorded == 3


# -- scheduler -------------------------------------------------------------------------------


def test_scheduler_runs_due_tasks_and_survives_failures() -> None:
    calls: list[str] = []

    def ok() -> None:
        calls.append("ok")

    def boom() -> None:
        calls.append("boom")
        raise RuntimeError("check failed")

    tasks = [scheduler.Task("fast", 10, ok), scheduler.Task("slow", 60, boom)]
    last: dict[str, float] = {}
    assert scheduler.run_tasks(tasks, last, 0.0) == {"fast": True, "slow": False}
    assert scheduler.run_tasks(tasks, last, 5.0) == {}
    assert scheduler.run_tasks(tasks, last, 10.0) == {"fast": True}
    assert [t.name for t in scheduler.due(tasks, last, 61.0)] == ["fast", "slow"]
    assert calls == ["ok", "boom", "ok"]


def test_scheduler_loop_ticks_until_the_limit() -> None:
    now = [0.0]
    calls: list[float] = []

    def tick(seconds: float) -> None:
        now[0] += seconds

    tasks = [scheduler.Task("t", 10, lambda: calls.append(now[0]))]
    results = scheduler.loop(tasks, tick_s=5, clock=lambda: now[0], sleep=tick, max_ticks=5)
    assert results == {"t": True} and calls == [0.0, 10.0, 20.0]
    assert scheduler.loop(tasks, once=True) == {"t": True}


def test_default_tasks_include_the_slot_guard() -> None:
    names = [t.name for t in scheduler.default_tasks("postgresql://x/y", "localhost:9092")]
    assert names == ["slot_guard", "consumer_lag", "latency", "reconcile"]


def test_balance_drill_registers_only_the_outbox_contracts() -> None:
    pytest.importorskip("pyspark")  # the drill drives the Spark balance job
    from streaming.ops.balance_drill import outbox_contracts

    contracts = outbox_contracts()
    assert {c.event_type for c in contracts} == {
        "AccountOpened",
        "TransactionPosted",
        "LoanStatusChanged",
    }
    assert all(c.subject().startswith("e1bank.events.account-e1bank.events.") for c in contracts)
