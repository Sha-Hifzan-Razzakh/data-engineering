"""Postgres sink for ``balance_and_alerts`` (P4 columns tab: gold sink tables).

Pure psycopg, no Spark, so every write is tested against a real Postgres. All writes for
one micro-batch run in one transaction, and every write is idempotent, so a batch Spark
retries (or a topic replayed from the start) leaves the tables exactly as they were:

* ``account_ref``: upsert; an AccountOpened completes an inferred row in place;
* ``account_balance_live``: an older event never overwrites a newer one;
* ``alert`` / ``alert_event``: each event counts once per alert, so ``occurrences`` is the
  number of distinct events in the window, never inflated by replays;
* ``stream_latency``: first measurement per event wins.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import psycopg

from streaming.spark.alert_config import AlertConfig, AlertRule, alert_id, window_start

log = logging.getLogger("streaming.spark.pg_sink")

DDL_PATH = Path(__file__).resolve().parents[1] / "sql" / "gold_stream.sql"
STREAM_NAME = "balance_and_alerts"


@dataclass(frozen=True)
class Hit:
    """One event that fires one rule."""

    rule: str
    account_id: int
    event_id: str
    event_ts: datetime
    trans_id: int | None = None
    amount_aed: Decimal | None = None
    balance_aed: Decimal | None = None
    threshold_aed: Decimal | None = None

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> Hit:
        return cls(
            rule=str(row["rule"]),
            account_id=int(row["account_id"]),
            event_id=str(row["event_id"]),
            event_ts=_utc(row["event_ts"]),
            trans_id=None if row.get("trans_id") is None else int(row["trans_id"]),
            amount_aed=row.get("amount_aed"),
            balance_aed=row.get("balance_aed"),
            threshold_aed=row.get("threshold_aed"),
        )


@dataclass(frozen=True)
class RecordedAlerts:
    """What :func:`record_hits` changed."""

    new_alert_ids: tuple[str, ...]
    touched_alert_ids: tuple[str, ...]
    new_events: int


def _utc(ts: datetime) -> datetime:
    return ts.replace(tzinfo=UTC) if ts.tzinfo is None else ts.astimezone(UTC)


def ensure_tables(conn: psycopg.Connection[Any], ddl_path: Path = DDL_PATH) -> None:
    """Create the gold sink tables if missing (idempotent)."""
    conn.execute(ddl_path.read_text(encoding="utf-8"))


def czk_to_aed(conn: psycopg.Connection[Any], fallback: Decimal) -> tuple[Decimal, str]:
    """Latest AED-per-CZK rate from ``silver.fx_rate_daily``, else the configured fallback.

    Returns ``(rate, source)`` where source is ``fx_rate_daily`` or ``fallback``.
    """
    exists = conn.execute("SELECT to_regclass('silver.fx_rate_daily') IS NOT NULL").fetchone()
    if exists and exists[0]:
        row = conn.execute(
            """SELECT aed_per_unit FROM silver.fx_rate_daily
               WHERE currency = 'CZK' AND aed_per_unit IS NOT NULL
               ORDER BY rate_date DESC LIMIT 1"""
        ).fetchone()
        if row and row[0] is not None:
            return Decimal(row[0]), "fx_rate_daily"
    return fallback, "fallback"


def upsert_account_refs(conn: psycopg.Connection[Any], rows: Iterable[Mapping[str, Any]]) -> int:
    """AccountOpened → ``account_ref``; completes an inferred row in place."""
    data = [
        (r["account_id"], r["district_id"], r["owner_client_id"], r["opened_date"]) for r in rows
    ]
    if not data:
        return 0
    with conn.cursor() as cur:
        cur.executemany(
            """INSERT INTO gold.account_ref
                   (account_id, district_id, owner_client_id, opened_date, is_inferred, updated_at)
               VALUES (%s, %s, %s, %s, false, now())
               ON CONFLICT (account_id) DO UPDATE SET
                   district_id = EXCLUDED.district_id,
                   owner_client_id = EXCLUDED.owner_client_id,
                   opened_date = EXCLUDED.opened_date,
                   is_inferred = false,
                   updated_at = now()
               WHERE gold.account_ref.is_inferred
                  OR gold.account_ref.district_id IS DISTINCT FROM EXCLUDED.district_id
                  OR gold.account_ref.owner_client_id IS DISTINCT FROM EXCLUDED.owner_client_id
                  OR gold.account_ref.opened_date IS DISTINCT FROM EXCLUDED.opened_date""",
            data,
        )
    return len(data)


def infer_missing_refs(
    conn: psycopg.Connection[Any], account_ids: Iterable[int], now: datetime | None = None
) -> list[int]:
    """Create inferred ``account_ref`` rows for accounts seen before their AccountOpened."""
    ids = sorted({int(a) for a in account_ids})
    if not ids:
        return []
    rows = conn.execute(
        """INSERT INTO gold.account_ref (account_id, is_inferred, inferred_at, updated_at)
           SELECT a, true, %s, %s FROM unnest(%s::bigint[]) AS a
           ON CONFLICT (account_id) DO NOTHING
           RETURNING account_id""",
        (now or datetime.now(UTC), now or datetime.now(UTC), ids),
    ).fetchall()
    inferred = [int(r[0]) for r in rows]
    if inferred:
        log.warning(
            "inferred %d account_ref rows before AccountOpened: %s", len(inferred), inferred[:20]
        )
    return inferred


def unresolved_inferred(
    conn: psycopg.Connection[Any], hours: int, now: datetime | None = None
) -> list[int]:
    """Inferred accounts still without an AccountOpened after ``hours``."""
    cutoff = (now or datetime.now(UTC)) - timedelta(hours=hours)
    rows = conn.execute(
        """SELECT account_id FROM gold.account_ref
           WHERE is_inferred AND inferred_at < %s ORDER BY account_id""",
        (cutoff,),
    ).fetchall()
    return [int(r[0]) for r in rows]


def upsert_balances(conn: psycopg.Connection[Any], rows: Iterable[Mapping[str, Any]]) -> int:
    """Latest balance per account; an older event never overwrites a newer one."""
    data = [
        (
            r["account_id"],
            r["balance_czk"],
            r["balance_aed"],
            r["last_trans_id"],
            r["last_trans_date"],
            str(r["last_event_id"]),
            _utc(r["last_event_ts"]),
        )
        for r in rows
    ]
    if not data:
        return 0
    with conn.cursor() as cur:
        cur.executemany(
            """INSERT INTO gold.account_balance_live AS t
                   (account_id, balance_czk, balance_aed, last_trans_id, last_trans_date,
                    last_event_id, last_event_ts, updated_at)
               VALUES (%s, %s, %s, %s, %s, %s::uuid, %s, now())
               ON CONFLICT (account_id) DO UPDATE SET
                   balance_czk = EXCLUDED.balance_czk,
                   balance_aed = EXCLUDED.balance_aed,
                   last_trans_id = EXCLUDED.last_trans_id,
                   last_trans_date = EXCLUDED.last_trans_date,
                   last_event_id = EXCLUDED.last_event_id,
                   last_event_ts = EXCLUDED.last_event_ts,
                   updated_at = now()
               WHERE (EXCLUDED.last_event_ts, EXCLUDED.last_trans_id)
                     > (t.last_event_ts, t.last_trans_id)""",
            data,
        )
    return len(data)


def record_debits(
    conn: psycopg.Connection[Any], rows: Iterable[Mapping[str, Any]]
) -> list[tuple[int, date]]:
    """Store debit events once; returns the (account, date) pairs the batch touched."""
    data = [
        (
            r["trans_id"],
            r["account_id"],
            r["trans_date"],
            str(r["event_id"]),
            _utc(r["event_ts"]),
            r.get("amount_aed"),
        )
        for r in rows
    ]
    if not data:
        return []
    with conn.cursor() as cur:
        cur.executemany(
            """INSERT INTO gold.account_debit_event
                   (trans_id, account_id, trans_date, event_id, event_ts, amount_aed)
               VALUES (%s, %s, %s, %s, %s, %s)
               ON CONFLICT (trans_id) DO NOTHING""",
            data,
        )
    return sorted({(int(d[1]), d[2]) for d in data})


def burst_hits(
    conn: psycopg.Connection[Any], rule: AlertRule, days: Sequence[tuple[int, date]]
) -> list[Hit]:
    """DEBIT_BURST: every debit on an (account, date) whose count reached ``min_debits``."""
    if not days:
        return []
    min_debits = int(rule.params.get("min_debits", 6))
    rows = conn.execute(
        """WITH touched AS (
               SELECT * FROM unnest(%s::bigint[], %s::date[]) AS t(account_id, trans_date)
           ), busy AS (
               SELECT d.account_id, d.trans_date
               FROM gold.account_debit_event d JOIN touched USING (account_id, trans_date)
               GROUP BY d.account_id, d.trans_date
               HAVING count(*) >= %s
           )
           SELECT d.account_id, d.event_id, d.event_ts, d.trans_id, d.amount_aed
           FROM gold.account_debit_event d JOIN busy USING (account_id, trans_date)
           ORDER BY d.account_id, d.event_ts, d.trans_id""",
        ([a for a, _ in days], [d for _, d in days], min_debits),
    ).fetchall()
    return [
        Hit(
            rule=rule.id,
            account_id=int(r[0]),
            event_id=str(r[1]),
            event_ts=_utc(r[2]),
            trans_id=int(r[3]),
            amount_aed=r[4],
            threshold_aed=Decimal(min_debits),
        )
        for r in rows
    ]


def record_hits(
    conn: psycopg.Connection[Any], hits: Iterable[Hit], config: AlertConfig
) -> RecordedAlerts:
    """Turn rule hits into alerts: one per (rule, account, window), each event counted once."""
    rules = config.by_id
    alerts: dict[str, tuple[Any, ...]] = {}
    events: list[tuple[Any, ...]] = []
    for h in hits:
        start = window_start(h.event_ts, config.window_minutes)
        aid = alert_id(h.rule, h.account_id, start)
        severity = rules[h.rule].severity if h.rule in rules else "medium"
        current = alerts.get(aid)
        if current is None or h.event_ts < current[8]:
            alerts[aid] = (
                aid,
                h.rule,
                severity,
                h.account_id,
                start,
                h.trans_id,
                h.amount_aed,
                h.balance_aed,
                h.event_ts,
                h.threshold_aed,
            )
        events.append((aid, h.event_id, h.event_ts, h.trans_id, h.amount_aed, h.balance_aed))
    if not alerts:
        return RecordedAlerts((), (), 0)

    with conn.cursor() as cur:
        new_ids: list[str] = []
        for row in alerts.values():
            cur.execute(
                """INSERT INTO gold.alert
                       (alert_id, rule, severity, account_id, window_start, first_trans_id,
                        amount_aed, balance_aed, first_event_ts, last_event_ts, threshold_aed,
                        occurrences, detected_ts, delivery_status)
                   VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 0, now(), 'pending')
                   ON CONFLICT (alert_id) DO NOTHING
                   RETURNING alert_id""",
                (*row[:8], row[8], row[8], row[9]),
            )
            got = cur.fetchone()
            if got:
                new_ids.append(str(got[0]).strip())
        before = conn.execute("SELECT count(*) FROM gold.alert_event").fetchone()
        cur.executemany(
            """INSERT INTO gold.alert_event
                   (alert_id, event_id, event_ts, trans_id, amount_aed, balance_aed)
               VALUES (%s, %s, %s, %s, %s, %s)
               ON CONFLICT (alert_id, event_id) DO NOTHING""",
            events,
        )
        after = conn.execute("SELECT count(*) FROM gold.alert_event").fetchone()
        touched = sorted(alerts)
        # Recompute from alert_event: first event (and its values) and the count.
        cur.execute(
            """WITH agg AS (
                   SELECT alert_id, count(*) AS n,
                          min(event_ts) AS first_ts, max(event_ts) AS last_ts
                   FROM gold.alert_event WHERE alert_id = ANY(%s) GROUP BY alert_id
               ), first_ev AS (
                   SELECT DISTINCT ON (alert_id) alert_id, trans_id, amount_aed, balance_aed
                   FROM gold.alert_event WHERE alert_id = ANY(%s)
                   ORDER BY alert_id, event_ts, trans_id NULLS LAST, event_id
               )
               UPDATE gold.alert a SET
                   occurrences = agg.n,
                   first_event_ts = agg.first_ts,
                   last_event_ts = agg.last_ts,
                   first_trans_id = first_ev.trans_id,
                   amount_aed = first_ev.amount_aed,
                   balance_aed = first_ev.balance_aed
               FROM agg JOIN first_ev USING (alert_id)
               WHERE a.alert_id = agg.alert_id
                 AND (a.occurrences, a.first_event_ts, a.last_event_ts)
                     IS DISTINCT FROM (agg.n, agg.first_ts, agg.last_ts)""",
            (touched, touched),
        )
    added = int(after[0] if after else 0) - int(before[0] if before else 0)
    return RecordedAlerts(tuple(new_ids), tuple(touched), added)


def record_latency(
    conn: psycopg.Connection[Any],
    rows: Iterable[Mapping[str, Any]],
    sink_ts: datetime | None = None,
    retention_days: int = 7,
) -> int:
    """First commit-to-sink measurement per event; prunes rows older than the retention."""
    sink = sink_ts or datetime.now(UTC)
    data = []
    for r in rows:
        commit = _utc(r["commit_ts"])
        data.append(
            (
                STREAM_NAME,
                str(r["event_ref"]),
                commit,
                _utc(r["kafka_ts"]),
                sink,
                max(0, int((sink - commit).total_seconds() * 1000)),
            )
        )
    with conn.cursor() as cur:
        if data:
            cur.executemany(
                """INSERT INTO gold.stream_latency
                       (stream, event_ref, commit_ts, kafka_ts, sink_ts, latency_ms)
                   VALUES (%s, %s, %s, %s, %s, %s)
                   ON CONFLICT (stream, event_ref) DO NOTHING""",
                data,
            )
        cur.execute(
            "DELETE FROM gold.stream_latency WHERE sink_ts < %s",
            (sink - timedelta(days=retention_days),),
        )
    return len(data)


def pending_alerts(conn: psycopg.Connection[Any], limit: int = 500) -> list[dict[str, Any]]:
    """Alerts not yet confirmed by RabbitMQ, oldest first (re-sent until confirmed)."""
    cur = conn.execute(
        """SELECT alert_id, rule, severity, account_id, window_start, first_trans_id,
                  amount_aed, balance_aed, threshold_aed, first_event_ts, last_event_ts,
                  occurrences, detected_ts
           FROM gold.alert WHERE delivery_status = 'pending'
           ORDER BY detected_ts, alert_id LIMIT %s""",
        (limit,),
    )
    names = [d.name for d in cur.description or []]
    return [
        dict(zip(names, r, strict=True)) | {"alert_id": str(r[0]).strip()} for r in cur.fetchall()
    ]


def mark_sent(conn: psycopg.Connection[Any], alert_ids: Sequence[str]) -> int:
    if not alert_ids:
        return 0
    cur = conn.execute(
        """UPDATE gold.alert SET delivery_status = 'sent'
           WHERE alert_id = ANY(%s) AND delivery_status = 'pending'""",
        (list(alert_ids),),
    )
    return cur.rowcount


def mark_delivered(
    conn: psycopg.Connection[Any], alert_id_: str, at: datetime | None = None
) -> bool:
    """Consumer ack: record ``delivered_at`` once (later acks of a duplicate are ignored)."""
    cur = conn.execute(
        """UPDATE gold.alert SET delivered_at = %s
           WHERE alert_id = %s AND delivered_at IS NULL""",
        (at or datetime.now(UTC), alert_id_),
    )
    return cur.rowcount == 1


def mark_dead_lettered(conn: psycopg.Connection[Any], alert_id_: str) -> bool:
    cur = conn.execute(
        """UPDATE gold.alert SET delivery_status = 'dead_lettered'
           WHERE alert_id = %s AND delivery_status <> 'dead_lettered'""",
        (alert_id_,),
    )
    return cur.rowcount == 1


__all__ = [
    "Hit",
    "RecordedAlerts",
    "burst_hits",
    "czk_to_aed",
    "ensure_tables",
    "infer_missing_refs",
    "mark_dead_lettered",
    "mark_delivered",
    "mark_sent",
    "pending_alerts",
    "record_debits",
    "record_hits",
    "record_latency",
    "unresolved_inferred",
    "upsert_account_refs",
    "upsert_balances",
]
