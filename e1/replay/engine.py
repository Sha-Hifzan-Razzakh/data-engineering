"""Stage Berka into ``replay`` and move it into ``src`` one replay day at a time.

Each replay day runs as ONE database transaction: either every row of that day lands in ``src``
and the clock moves, or nothing does. Loans recorded as finished (A or B) are inserted as
running (A as C, B as D) and switched to their recorded status on their maturity date.

The same transaction writes the day's business events to ``src.outbox`` (AccountOpened,
TransactionPosted, LoanStatusChanged), so an event exists if and only if its change committed.
Debezium's outbox event router publishes them to ``e1bank.events.account``.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path

import psycopg
from psycopg import sql

from e1.replay.parse import FILES, iter_entity, missing_files

log = logging.getLogger(__name__)

LOAD_ORDER = (
    "district",
    "account",
    "client",
    "disposition",
    "standing_order",
    "transaction",
    "loan",
    "card",
)
SRC_TABLES = (
    "outbox",
    "card",
    "loan",
    "transaction",
    "standing_order",
    "disposition",
    "client",
    "account",
    "district",
)

DERIVE_SQL = (
    # A client appears on the opening date of their first account.
    """UPDATE replay.client c SET first_date = f.first_date
       FROM (SELECT d.client_id, min(a.opened_date) AS first_date
             FROM replay.disposition d JOIN replay.account a USING (account_id)
             GROUP BY d.client_id) f
       WHERE c.client_id = f.client_id""",
    # Finished loans start as running; maturity is grant date plus duration months.
    """UPDATE replay.loan SET
         insert_status = CASE final_status WHEN 'A' THEN 'C' WHEN 'B' THEN 'D'
                                           ELSE final_status END,
         maturity_date = (granted_date + make_interval(months => duration))::date""",
    "ANALYZE replay.account, replay.client, replay.transaction, replay.loan, replay.card",
)

# Business events, written after the day's changes and in their order (an account's
# AccountOpened before its first TransactionPosted), so the outbox's WAL order is the event
# order. Payload fields follow the P4 columns tab; amounts stay text to avoid float rounding.
OUTBOX_STATEMENTS: tuple[str, ...] = (
    """INSERT INTO src.outbox (aggregate_type, aggregate_id, event_type, event_version, payload)
       SELECT 'account', a.account_id::text, 'AccountOpened', 1,
              jsonb_build_object(
                  'account_id', a.account_id,
                  'district_id', a.district_id,
                  'owner_client_id', d.client_id,
                  'opened_date', a.opened_date::text,
                  'replay_date', %(day)s::date::text)
       FROM src.account a
       JOIN src.disposition d ON d.account_id = a.account_id AND d.type = 'OWNER'
       WHERE a.opened_date = %(day)s
       ORDER BY a.account_id""",
    """INSERT INTO src.outbox (aggregate_type, aggregate_id, event_type, event_version, payload)
       SELECT 'account', t.account_id::text, 'TransactionPosted', 1,
              jsonb_build_object(
                  'trans_id', t.trans_id,
                  'account_id', t.account_id,
                  'trans_date', t.trans_date::text,
                  'type', t.type,
                  'k_symbol', t.k_symbol,
                  'amount', t.amount::text,
                  'balance_after', t.balance::text,
                  'replay_date', %(day)s::date::text)
       FROM src.transaction t
       WHERE t.trans_date = %(day)s
       ORDER BY t.trans_id""",
    # The maturity flip above ran in this transaction; replay.loan knows both statuses.
    """INSERT INTO src.outbox (aggregate_type, aggregate_id, event_type, event_version, payload)
       SELECT 'account', r.account_id::text, 'LoanStatusChanged', 1,
              jsonb_build_object(
                  'loan_id', r.loan_id,
                  'account_id', r.account_id,
                  'old_status', r.insert_status,
                  'new_status', r.final_status,
                  'replay_date', %(day)s::date::text)
       FROM replay.loan r
       JOIN src.loan l ON l.loan_id = r.loan_id
       WHERE r.maturity_date = %(day)s AND r.final_status IN ('A', 'B')
         AND r.insert_status <> r.final_status AND l.status = r.final_status
       ORDER BY r.loan_id""",
)

DAY_STATEMENTS: list[str] = [
    """INSERT INTO src.account (account_id, district_id, frequency, opened_date)
       SELECT account_id, district_id, frequency, opened_date
       FROM replay.account WHERE opened_date = %(day)s""",
    """INSERT INTO src.client (client_id, birth_number, district_id)
       SELECT client_id, birth_number, district_id
       FROM replay.client WHERE first_date = %(day)s""",
    """INSERT INTO src.disposition (disp_id, client_id, account_id, type)
       SELECT d.disp_id, d.client_id, d.account_id, d.type
       FROM replay.disposition d JOIN replay.account a USING (account_id)
       WHERE a.opened_date = %(day)s""",
    # order.asc has no date: standing orders appear with their account.
    """INSERT INTO src.standing_order (order_id, account_id, bank_to, account_to, amount, k_symbol)
       SELECT o.order_id, o.account_id, o.bank_to, o.account_to, o.amount, o.k_symbol
       FROM replay.standing_order o JOIN replay.account a USING (account_id)
       WHERE a.opened_date = %(day)s""",
    """INSERT INTO src.transaction (trans_id, account_id, trans_date, type, operation, amount,
                                    balance, k_symbol, bank, account)
       SELECT trans_id, account_id, trans_date, type, operation, amount,
              balance, k_symbol, bank, account
       FROM replay.transaction WHERE trans_date = %(day)s""",
    """INSERT INTO src.loan (loan_id, account_id, granted_date, amount, duration, payments, status)
       SELECT loan_id, account_id, granted_date, amount, duration, payments, insert_status
       FROM replay.loan WHERE granted_date = %(day)s""",
    """UPDATE src.loan l SET status = r.final_status
       FROM replay.loan r
       WHERE r.loan_id = l.loan_id AND r.maturity_date = %(day)s
         AND r.final_status IN ('A', 'B') AND l.status <> r.final_status""",
    """INSERT INTO src.card (card_id, disp_id, type, issued_date)
       SELECT card_id, disp_id, type, issued_date
       FROM replay.card WHERE issued_date = %(day)s""",
    # Balance after the day's last transaction (highest trans_id that day).
    """UPDATE src.account a SET current_balance = t.balance
       FROM (SELECT DISTINCT ON (account_id) account_id, balance
             FROM replay.transaction WHERE trans_date = %(day)s
             ORDER BY account_id, trans_id DESC) t
       WHERE a.account_id = t.account_id AND a.current_balance <> t.balance""",
    *OUTBOX_STATEMENTS,
    "UPDATE src.replay_clock SET replay_date = %(day)s, advanced_at = now() WHERE id = 1",
]


@dataclass(frozen=True)
class ReplayStatus:
    """Where the replay stands."""

    replay_date: date | None
    first_date: date | None
    last_date: date | None
    staged_transactions: int
    src_transactions: int

    @property
    def days_remaining(self) -> int:
        if self.replay_date is None or self.last_date is None:
            return 0
        return max((self.last_date - self.replay_date).days, 0)


class ReplayError(RuntimeError):
    """The replay can't run in the database's current state."""


def init(dsn: str, data_dir: Path, *, reset: bool = False) -> dict[str, int]:
    """Stage every Berka file into ``replay``, load districts into ``src`` and set the clock.

    Returns the staged row count per entity. Refuses to run over replayed data unless ``reset``.
    """
    missing = missing_files(data_dir)
    if missing:
        raise ReplayError(f"missing Berka files in {data_dir}: {', '.join(missing)}")
    counts: dict[str, int] = {}
    with psycopg.connect(dsn, autocommit=True) as conn:
        _require_schema(conn)
        started = conn.execute("SELECT count(*) FROM src.replay_clock").fetchone()
        if started and started[0] and not reset:
            raise ReplayError("replay already initialised; pass reset=True to start over")
        with conn.transaction():
            conn.execute("TRUNCATE src.replay_clock")
            conn.execute(
                sql.SQL("TRUNCATE {} RESTART IDENTITY").format(
                    sql.SQL(", ").join(sql.Identifier("src", t) for t in SRC_TABLES)
                )
            )
            conn.execute(
                sql.SQL("TRUNCATE {}").format(
                    sql.SQL(", ").join(
                        sql.Identifier(*FILES[e].table.split(".")) for e in LOAD_ORDER
                    )
                )
            )
            for entity in LOAD_ORDER:
                counts[entity] = _copy_entity(conn, data_dir, entity)
            for statement in DERIVE_SQL[:-1]:
                conn.execute(statement)
            conn.execute("""INSERT INTO src.district SELECT *, now(), now() FROM replay.district""")
            conn.execute(
                """INSERT INTO src.replay_clock (id, replay_date, advanced_at)
                   SELECT 1, min(opened_date) - 1, now() FROM replay.account"""
            )
        conn.execute(DERIVE_SQL[-1])  # ANALYZE after commit so the planner sees the staged rows
    log.info("replay staged: %s", counts)
    return counts


def advance(dsn: str, days: int = 1) -> list[date]:
    """Replay the next ``days`` days into ``src``, one transaction per day.

    Stops at the last staged date. Returns the days replayed.
    """
    if days < 1:
        raise ValueError("days must be at least 1")
    replayed: list[date] = []
    # autocommit: each `conn.transaction()` below is a real BEGIN/COMMIT, not a savepoint.
    with psycopg.connect(dsn, autocommit=True) as conn:
        clock, last = _clock_and_last(conn)
        day = clock
        for _ in range(days):
            day = day + timedelta(days=1)
            if day > last:
                break
            with conn.transaction():
                for statement in DAY_STATEMENTS:
                    conn.execute(statement, {"day": day})
            replayed.append(day)
    if replayed:
        log.info("replayed %s to %s", replayed[0], replayed[-1])
    return replayed


def status(dsn: str) -> ReplayStatus:
    """Current clock, staged range and row counts."""
    with psycopg.connect(dsn) as conn:
        _require_schema(conn)
        clock = conn.execute("SELECT replay_date FROM src.replay_clock WHERE id = 1").fetchone()
        span = conn.execute(
            "SELECT min(opened_date), (SELECT max(trans_date) FROM replay.transaction)"
            " FROM replay.account"
        ).fetchone()
        staged = conn.execute("SELECT count(*) FROM replay.transaction").fetchone()
        loaded = conn.execute("SELECT count(*) FROM src.transaction").fetchone()
    return ReplayStatus(
        replay_date=clock[0] if clock else None,
        first_date=span[0] if span else None,
        last_date=span[1] if span else None,
        staged_transactions=int(staged[0]) if staged else 0,
        src_transactions=int(loaded[0]) if loaded else 0,
    )


def prune_outbox(dsn: str, older_than_days: int = 7) -> int:
    """Delete outbox rows older than ``older_than_days`` (the router ignores deletes).

    Uses the replay clock, not wall time, so replayed history ages at replay speed.
    Returns the number of rows deleted.
    """
    if older_than_days < 0:
        raise ValueError("older_than_days must be zero or more")
    with psycopg.connect(dsn) as conn:
        _require_schema(conn)
        deleted = conn.execute(
            """DELETE FROM src.outbox o
               USING src.replay_clock c
               WHERE c.id = 1
                 AND (o.payload->>'replay_date')::date < c.replay_date - %(days)s::int""",
            {"days": older_than_days},
        ).rowcount
    log.info("pruned %s outbox rows older than %s replay days", deleted, older_than_days)
    return deleted


def _copy_entity(conn: psycopg.Connection, data_dir: Path, entity: str) -> int:
    spec = FILES[entity]
    statement = sql.SQL("COPY {} ({}) FROM STDIN").format(
        sql.Identifier(*spec.table.split(".")),
        sql.SQL(", ").join(sql.Identifier(c) for c in spec.columns),
    )
    count = 0
    with conn.cursor() as cur, cur.copy(statement) as copy:
        for row in iter_entity(data_dir, entity):
            copy.write_row(row)
            count += 1
    return count


def _require_schema(conn: psycopg.Connection) -> None:
    found = conn.execute(
        "SELECT to_regclass('src.replay_clock'), to_regclass('replay.transaction')"
    )
    row = found.fetchone()
    if not row or row[0] is None or row[1] is None:
        raise ReplayError("src and replay schemas missing: run `engine db upgrade` first")


def _clock_and_last(conn: psycopg.Connection) -> tuple[date, date]:
    _require_schema(conn)
    clock = conn.execute("SELECT replay_date FROM src.replay_clock WHERE id = 1").fetchone()
    if not clock:
        raise ReplayError("replay not initialised: run `replay init` first")
    last = conn.execute(
        "SELECT greatest((SELECT max(trans_date) FROM replay.transaction),"
        " (SELECT max(maturity_date) FROM replay.loan WHERE final_status IN ('A','B')))"
    ).fetchone()
    if not last or last[0] is None:
        raise ReplayError("replay staging is empty: run `replay init` first")
    return clock[0], last[0]
