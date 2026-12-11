"""End-to-end check of ``balance_and_alerts`` against the running stream stack (stream workflow).

Run after ``python -m streaming.cdc_smoke`` (which replays the Berka fixture through
Postgres, so the outbox events are on ``e1bank.events.account``) and
``python -m streaming.rabbit_setup``. Steps:

1. wait until the events topic is quiet, then run the job with ``availableNow`` and a test
   rule file (``LARGE_DEBIT`` at a low threshold so the small fixture fires it):
   * every account with transactions has a live balance equal to ``src.account``;
   * ``LARGE_DEBIT`` occurrences equal the qualifying debits in ``src.transaction``;
   * every alert was published and confirmed (``sent``); no inferred account is left;
2. commit a new large debit in Postgres (transaction plus outbox row, as the replay does)
   and continue the same checkpoint: the new balance reaches ``account_balance_live`` and
   the debit raises an alert; commit-to-sink latency is reported (over 10 s only warns);
3. rerun from the earliest offsets under a new checkpoint (offset reset): no alert, event
   or balance changes and nothing is published again;
4. consume ``alerts.notify`` failing one alert: it is retried, rejected on the third
   attempt and dead-lettered to ``alerts.dead``; draining that queue marks it
   ``dead_lettered``; the others get ``delivered_at``.

    python -m streaming.spark.balance_e2e
"""

from __future__ import annotations

import dataclasses
import logging
import os
import tempfile
import time
import uuid
from decimal import Decimal
from pathlib import Path
from typing import Any

import psycopg
import yaml

from streaming import alerts_consumer
from streaming.spark import balance_and_alerts, pg_sink
from streaming.spark.alert_config import (
    DEBIT_TYPES,
    DEFAULT_RULES_PATH,
    AlertConfig,
    JobSettings,
    load_config,
)

log = logging.getLogger("streaming.spark.balance_e2e")

E2E_LARGE_DEBIT_AED = 1000
LATENCY_TARGET_MS = 10_000


def _end_offset(bootstrap: str, topic: str) -> int:
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": f"e2e-{uuid.uuid4()}"})
    try:
        meta = consumer.list_topics(topic, timeout=30)
        return sum(
            consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=30)[1]
            for p in meta.topics[topic].partitions
        )
    finally:
        consumer.close()


def wait_quiet(bootstrap: str, topic: str, quiet_s: float = 15.0, timeout_s: float = 300.0) -> int:
    """Wait until the topic has not grown for ``quiet_s`` seconds; returns its size."""
    deadline = time.monotonic() + timeout_s
    last, stable_since = _end_offset(bootstrap, topic), time.monotonic()
    while time.monotonic() < deadline:
        time.sleep(3)
        now = _end_offset(bootstrap, topic)
        if now != last:
            last, stable_since = now, time.monotonic()
        elif time.monotonic() - stable_since >= quiet_s:
            log.info("%s quiet at %d messages", topic, now)
            return now
    raise AssertionError(f"{topic} still growing after {timeout_s:.0f}s")


def wait_growth(bootstrap: str, topic: str, above: int, timeout_s: float = 120.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if _end_offset(bootstrap, topic) > above:
            return
        time.sleep(2)
    raise AssertionError(f"{topic}: no new event after {timeout_s:.0f}s")


def write_test_rules(root: str) -> Path:
    raw = yaml.safe_load(DEFAULT_RULES_PATH.read_text(encoding="utf-8"))
    for rule in raw["rules"]:
        if rule["id"] == "LARGE_DEBIT":
            rule["params"]["threshold_aed"] = E2E_LARGE_DEBIT_AED
    path = Path(root) / "alerts.e2e.yaml"
    path.write_text(yaml.safe_dump(raw, sort_keys=False), encoding="utf-8")
    return path


def run_once(spark: Any, settings: JobSettings, config: AlertConfig) -> None:
    query = balance_and_alerts.start(spark, settings, config, available_now=True)
    query.awaitTermination()
    if query.exception() is not None:
        raise AssertionError(f"job failed: {query.exception()}")


def publish_all(settings: JobSettings, config: AlertConfig) -> None:
    """Flush pending alerts beyond the per-batch publish limit."""
    while balance_and_alerts.publish_pending(settings, config):
        pass


def state(dsn: str) -> dict[str, Any]:
    with psycopg.connect(dsn) as conn:
        return {
            "alerts": conn.execute(
                "SELECT alert_id, occurrences, last_event_ts FROM gold.alert ORDER BY alert_id"
            ).fetchall(),
            "alert_events": conn.execute("SELECT count(*) FROM gold.alert_event").fetchone(),
            "balances": conn.execute(
                "SELECT account_id, balance_czk, last_trans_id FROM gold.account_balance_live"
                " ORDER BY account_id"
            ).fetchall(),
        }


def check_balances_and_alerts(dsn: str, config: AlertConfig) -> None:
    with psycopg.connect(dsn) as conn:
        rate, source = pg_sink.czk_to_aed(conn, config.czk_to_aed_fallback)
        mismatched = conn.execute(
            """SELECT b.account_id, b.balance_czk, a.current_balance
               FROM gold.account_balance_live b JOIN src.account a USING (account_id)
               WHERE b.balance_czk <> a.current_balance"""
        ).fetchall()
        assert not mismatched, f"live balances differ from src.account: {mismatched[:10]}"
        with_tx = conn.execute("SELECT count(DISTINCT account_id) FROM src.transaction").fetchone()
        live = conn.execute("SELECT count(*) FROM gold.account_balance_live").fetchone()
        assert with_tx == live, f"accounts with transactions {with_tx} != live balances {live}"

        expected = conn.execute(
            """SELECT count(*) FROM src.transaction
               WHERE type = ANY(%s) AND round(amount * %s, 2) >= %s""",
            (list(DEBIT_TYPES), rate, Decimal(E2E_LARGE_DEBIT_AED)),
        ).fetchone()
        got = conn.execute(
            "SELECT coalesce(sum(occurrences), 0) FROM gold.alert WHERE rule = 'LARGE_DEBIT'"
        ).fetchone()
        assert expected is not None and got is not None
        assert int(expected[0]) > 0, "fixture has no debit over the e2e threshold"
        assert int(got[0]) == int(expected[0]), (
            f"LARGE_DEBIT occurrences {got[0]} != src {expected[0]}"
        )

        statuses: dict[str, int] = dict(
            conn.execute(
                "SELECT delivery_status, count(*) FROM gold.alert GROUP BY delivery_status"
            ).fetchall()
        )
        assert set(statuses) == {"sent"}, f"alerts not all confirmed: {statuses}"
        inferred = conn.execute(
            "SELECT count(*) FROM gold.account_ref WHERE is_inferred"
        ).fetchone()
        assert inferred == (0,), f"inferred accounts left unresolved: {inferred}"
    log.info(
        "balances match src for %s accounts; LARGE_DEBIT occurrences %s (rate %s from %s); "
        "alerts %s",
        live,
        expected[0],
        rate,
        source,
        statuses,
    )


def commit_large_debit(dsn: str) -> tuple[int, int, Decimal]:
    """A new large debit, written with its outbox event in one transaction (as the replay)."""
    with psycopg.connect(dsn) as conn:
        row = conn.execute(
            """SELECT t.account_id, a.current_balance, max(t.trans_date) OVER () + 1,
                      max(t.trans_id) OVER () + 1
               FROM src.transaction t JOIN src.account a USING (account_id)
               ORDER BY t.trans_id DESC LIMIT 1"""
        ).fetchone()
        assert row is not None
        account_id, balance, day, trans_id = int(row[0]), Decimal(row[1]), row[2], int(row[3])
        amount = Decimal("50000.00")
        after = balance - amount
        conn.execute(
            """INSERT INTO src.transaction
                   (trans_id, account_id, trans_date, type, operation, amount, balance)
               VALUES (%s, %s, %s, 'VYDAJ', 'VYBER', %s, %s)""",
            (trans_id, account_id, day, amount, after),
        )
        conn.execute(
            "UPDATE src.account SET current_balance = %s WHERE account_id = %s",
            (after, account_id),
        )
        conn.execute(
            """INSERT INTO src.outbox
                   (aggregate_type, aggregate_id, event_type, event_version, payload)
               VALUES ('account', %s, 'TransactionPosted', 1, jsonb_build_object(
                   'trans_id', %s::int, 'account_id', %s::int, 'trans_date', %s::date::text,
                   'type', 'VYDAJ', 'k_symbol', NULL, 'amount', %s::numeric::text,
                   'balance_after', %s::numeric::text, 'replay_date', %s::date::text))""",
            (str(account_id), trans_id, account_id, day, amount, after, day),
        )
    log.info("committed debit %s of %s CZK on account %s", trans_id, amount, account_id)
    return account_id, trans_id, after


def check_update_reached(dsn: str, account_id: int, trans_id: int, balance: Decimal) -> None:
    with psycopg.connect(dsn) as conn:
        live = conn.execute(
            "SELECT balance_czk, last_trans_id FROM gold.account_balance_live"
            " WHERE account_id = %s",
            (account_id,),
        ).fetchone()
        alert = conn.execute(
            """SELECT a.rule, a.delivery_status FROM gold.alert a
               JOIN gold.alert_event e USING (alert_id)
               WHERE e.trans_id = %s AND a.rule = 'LARGE_DEBIT'""",
            (trans_id,),
        ).fetchone()
        latency = conn.execute(
            """SELECT l.latency_ms FROM gold.stream_latency l
               JOIN gold.alert_event e ON e.event_id::text = l.event_ref
               WHERE e.trans_id = %s""",
            (trans_id,),
        ).fetchone()
        overall = conn.execute(
            """SELECT count(*), percentile_cont(0.5) WITHIN GROUP (ORDER BY latency_ms),
                      percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms)
               FROM gold.stream_latency"""
        ).fetchone()
    assert live == (balance, trans_id), f"update did not reach account_balance_live: {live}"
    assert alert is not None, "the new large debit raised no alert"
    ms = int(latency[0]) if latency else -1
    log.info("update reached gold: balance %s, alert %s; latency %d ms", balance, alert, ms)
    log.info("latency over all events: n=%s p50=%s ms p95=%s ms", *(overall or ()))
    if ms > LATENCY_TARGET_MS:
        log.warning("commit-to-sink latency %d ms is over the %d ms target", ms, LATENCY_TARGET_MS)
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as fh:
            fh.write(
                f"### balance_and_alerts latency\n\nnew debit commit→sink: {ms} ms "
                f"(target {LATENCY_TARGET_MS} ms, not enforced)\n\n"
            )


def check_consumer_and_dlx(dsn: str, url: str) -> None:
    with psycopg.connect(dsn) as conn:
        ids = [
            str(r[0]).strip()
            for r in conn.execute(
                "SELECT alert_id FROM gold.alert ORDER BY detected_ts, alert_id"
            ).fetchall()
        ]
    assert ids, "no alerts to consume"
    failing = ids[0]
    alerts_consumer.main(
        ["--url", url, "--dsn", dsn, "--idle-timeout", "8", "--fail-alert", failing]
    )
    alerts_consumer.main(["--url", url, "--dsn", dsn, "--idle-timeout", "8", "--dead"])
    with psycopg.connect(dsn) as conn:
        status = conn.execute(
            "SELECT delivery_status, delivered_at FROM gold.alert WHERE alert_id = %s", (failing,)
        ).fetchone()
        undelivered = conn.execute(
            """SELECT count(*) FROM gold.alert
               WHERE alert_id <> %s AND delivered_at IS NULL""",
            (failing,),
        ).fetchone()
    assert status is not None and status[0] == "dead_lettered" and status[1] is None, (
        f"alert {failing} rejected 3 times should be dead-lettered: {status}"
    )
    assert undelivered == (0,), f"{undelivered} alerts were not delivered"
    log.info("consumer: %d delivered, %s dead-lettered after 3 attempts", len(ids) - 1, failing)


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    root = tempfile.mkdtemp(prefix="balance-e2e-")
    config = load_config(write_test_rules(root))
    base = dataclasses.replace(JobSettings.from_env(), checkpoint_root=f"{root}/checkpoints")
    amqp = os.environ.get("RABBITMQ_AMQP_URL", "amqp://e1bank:e1bank@localhost:5672/%2F")
    base = dataclasses.replace(base, rabbitmq_url=amqp)

    size = wait_quiet(base.bootstrap, base.events_topic)
    spark = balance_and_alerts.build_session(shuffle_partitions=2)

    run_once(spark, base, config)
    publish_all(base, config)
    check_balances_and_alerts(base.dsn, config)

    account_id, trans_id, balance = commit_large_debit(base.dsn)
    wait_growth(base.bootstrap, base.events_topic, size)
    run_once(spark, base, config)
    publish_all(base, config)
    check_update_reached(base.dsn, account_id, trans_id, balance)

    before = state(base.dsn)
    replay = dataclasses.replace(base, checkpoint_version="v1-offset-reset")
    run_once(spark, replay, config)
    with psycopg.connect(base.dsn) as conn:
        pending = pg_sink.pending_alerts(conn)
    after = state(base.dsn)
    assert after == before, "offset-reset replay changed gold tables"
    assert not pending, f"replay left {len(pending)} alerts to re-send"
    log.info("offset-reset replay changed nothing")

    check_consumer_and_dlx(base.dsn, amqp)
    spark.stop()
    log.info("balance_and_alerts end to end OK")
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
