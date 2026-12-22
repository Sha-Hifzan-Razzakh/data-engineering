"""P1 gold facts: fact_transaction, fact_account_balance_daily, fact_loan, agg_account_month.

The build is incremental. ``gold.facts_state`` remembers the highest silver ``_run_id`` the facts
have caught up to and the replay day the snapshots reach. A run then:

1. finds the transactions silver changed since then (inserted, updated or soft-deleted);
2. gives any account gold has never seen an inferred ``dim_account`` member;
3. works out which account-days the balance snapshot must rebuild (from the earliest touched
   date, or from the day after the last snapshot, up to the replay clock);
4. checks that every needed day has a CZK rate in ``silver.fx_rate_daily`` (no rate, no AED:
   the run stops with return code 3 and writes nothing);
5. upserts the transaction fact, realigns owner and district keys with ``dim_account``,
   rebuilds the snapshot range, recomputes every loan, rebuilds the touched monthly aggregates;
6. reconciles gold against silver (transaction count and amount total; the snapshot's closing
   balances on the replay day against ``silver.account.current_balance_czk``) and stops with
   return code 3 if they disagree, again writing nothing;
7. moves ``gold.facts_state`` forward and runs ANALYZE.

Steps 1-7 share one transaction. SQL lives in ``sql/e1/p1/gold/facts/``, one statement per file.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

import psycopg
from psycopg import sql

from de_core.config import LoadedConfig, apply
from de_core.errors import QualityThresholdError, ReturnCode
from e1.p1.gold_dims import (
    DATE_END,
    DATE_START,
    GOLD_REFRESH_DIR,
    SQL_DIR,
    _close_run,
    _log_step,
    _open_run,
    ensure_gold_dimensions,
    replay_clock,
    stamp_dimension_runs,
)

log = logging.getLogger(__name__)

FACTS_DIR = SQL_DIR / "gold" / "facts"
STATE_TARGET = "p1_facts"
FACT_TABLES = (
    "gold.fact_transaction",
    "gold.fact_account_balance_daily",
    "gold.fact_loan",
    "gold.agg_account_month",
)

#: Steps in run order: file stem -> table it writes. Order differs from file names on purpose:
#: the snapshot range is needed for the FX coverage check before anything is written.
_STEPS: tuple[tuple[str, str], ...] = (
    ("010_touched_transactions", "_tx_touched"),
    ("020_inferred_accounts", "gold.dim_account"),
    ("050_snapshot_ranges", "_snap_range"),
    ("030_fact_transaction_delete", "gold.fact_transaction"),
    ("040_fact_transaction_upsert", "gold.fact_transaction"),
    ("045_fact_transaction_realign", "gold.fact_transaction"),
    ("055_snapshot_drop_deleted", "gold.fact_account_balance_daily"),
    ("060_snapshot_delete", "gold.fact_account_balance_daily"),
    ("070_snapshot_insert", "gold.fact_account_balance_daily"),
    ("080_fact_loan_upsert", "gold.fact_loan"),
    ("085_fact_loan_delete", "gold.fact_loan"),
    ("090_agg_month_delete", "gold.agg_account_month"),
    ("092_agg_month_drop_deleted", "gold.agg_account_month"),
    ("095_agg_month_insert", "gold.agg_account_month"),
)
_CHECK_AFTER = "050_snapshot_ranges"
#: Steps that only build working tables or remove rows; they don't count as data changes.
_SETUP = {"010_touched_transactions", "050_snapshot_ranges"}


@dataclass
class FactStep:
    step: str
    table: str
    rows: int = 0


@dataclass
class Reconciliation:
    entity: str
    silver_rows: int
    silver_total: Decimal
    gold_rows: int
    gold_total: Decimal

    @property
    def matches(self) -> bool:
        return self.silver_total == self.gold_total and (
            self.entity != "transaction" or self.silver_rows == self.gold_rows
        )


@dataclass
class FactsResult:
    run_id: int
    clock: date
    since: int
    silver_run_id: int
    return_code: ReturnCode = ReturnCode.SUCCESS
    steps: list[FactStep] = field(default_factory=list)
    reconciliation: list[Reconciliation] = field(default_factory=list)

    def step(self, name: str) -> FactStep:
        return next(s for s in self.steps if s.step == name)

    @property
    def changed(self) -> int:
        return sum(s.rows for s in self.steps if s.step not in _SETUP)


def ensure_gold_facts(conn: psycopg.Connection[Any]) -> None:
    """Create the dimensions (and FX table) and the facts with their partitions."""
    ensure_gold_dimensions(conn)


def _scalar(conn: psycopg.Connection[Any], query: str | sql.Composed, params: Any = None) -> Any:
    row = conn.execute(query, params).fetchone()
    return None if row is None else row[0]


def _state(conn: psycopg.Connection[Any]) -> int:
    since = _scalar(
        conn, "SELECT silver_run_id FROM gold.facts_state WHERE target = %s", (STATE_TARGET,)
    )
    return int(since or 0)


def _silver_high_water(conn: psycopg.Connection[Any]) -> int:
    return int(
        _scalar(
            conn,
            "SELECT greatest("
            " (SELECT coalesce(max(_run_id), 0) FROM silver.transaction),"
            " (SELECT coalesce(max(_run_id), 0) FROM silver.account),"
            " (SELECT coalesce(max(_run_id), 0) FROM silver.loan))",
        )
    )


def _clock(conn: psycopg.Connection[Any], as_of: date | None) -> date:
    if as_of is not None:
        return as_of
    clock = replay_clock(conn)
    if clock is not None:
        return clock
    latest = _scalar(conn, "SELECT max(trans_date) FROM silver.transaction WHERE NOT is_deleted")
    return latest if latest is not None else date.today()


def _ensure_dates(conn: psycopg.Connection[Any], run_id: int, clock: date) -> None:
    """dim_date must hold every date a fact points at, including loan maturities past 2027."""
    last = _scalar(conn, "SELECT max(maturity_date) FROM silver.loan WHERE NOT is_deleted")
    end = max(d for d in (DATE_END, clock, last) if d is not None)
    if end == DATE_END and _scalar(
        conn, "SELECT count(*) FROM gold.dim_date WHERE date_sk > 0"
    ) == ((DATE_END - DATE_START).days + 1):
        return
    path = GOLD_REFRESH_DIR / "010_dim_date.sql"
    conn.execute(
        sql.SQL(path.read_text(encoding="utf-8")),
        {"run_id": run_id, "start": DATE_START, "end": end},
    )


def missing_rates(conn: psycopg.Connection[Any], clock: date) -> list[date]:
    """Days the build needs a CZK rate for but ``silver.fx_rate_daily`` has none (at most 20)."""
    rows = conn.execute(
        """
        WITH needed AS (
            SELECT trans_date AS d FROM _tx_touched WHERE NOT is_deleted
            UNION
            SELECT granted_date FROM silver.loan WHERE NOT is_deleted
            UNION
            SELECT g::date FROM generate_series(
                (SELECT min(from_date) FROM _snap_range), %(clock)s::date, interval '1 day') AS g
            WHERE EXISTS (SELECT 1 FROM _snap_range)
        )
        SELECT n.d FROM needed AS n
        WHERE NOT EXISTS (
            SELECT 1 FROM silver.fx_rate_daily AS r WHERE r.currency = 'CZK' AND r.rate_date = n.d
        )
        ORDER BY n.d
        LIMIT 20
        """,
        {"clock": clock},
    ).fetchall()
    return [r[0] for r in rows]


def reconcile(conn: psycopg.Connection[Any], clock: date) -> list[Reconciliation]:
    """Gold against silver: transactions (rows, CZK total) and closing balances on ``clock``."""
    tx = conn.execute(
        "SELECT (SELECT count(*) FROM silver.transaction WHERE NOT is_deleted),"
        " (SELECT coalesce(sum(amount_czk), 0) FROM silver.transaction WHERE NOT is_deleted),"
        " (SELECT count(*) FROM gold.fact_transaction),"
        " (SELECT coalesce(sum(amount_czk), 0) FROM gold.fact_transaction)"
    ).fetchone()
    bal = conn.execute(
        "SELECT (SELECT count(*) FROM silver.account"
        "  WHERE NOT is_deleted AND opened_date <= %(c)s),"
        " (SELECT coalesce(sum(current_balance_czk), 0) FROM silver.account"
        "  WHERE NOT is_deleted AND opened_date <= %(c)s),"
        " (SELECT count(*) FROM gold.fact_account_balance_daily WHERE balance_date = %(c)s),"
        " (SELECT coalesce(sum(closing_balance_czk), 0) FROM gold.fact_account_balance_daily"
        "  WHERE balance_date = %(c)s)",
        {"c": clock},
    ).fetchone()
    assert tx is not None and bal is not None
    return [
        Reconciliation("transaction", int(tx[0]), Decimal(tx[1]), int(tx[2]), Decimal(tx[3])),
        Reconciliation(
            "account_balance", int(bal[0]), Decimal(bal[1]), int(bal[2]), Decimal(bal[3])
        ),
    ]


def _write_reconciliation(
    conn: psycopg.Connection[Any], run_id: int, recs: list[Reconciliation]
) -> None:
    for r in recs:
        conn.execute(
            "INSERT INTO ctl.reconciliation (run_id, entity, layer, row_count, amount_total,"
            " matches_source) VALUES (%s, %s, 'silver', %s, %s, NULL),"
            " (%s, %s, 'gold', %s, %s, %s)"
            " ON CONFLICT (run_id, entity, layer) DO UPDATE SET row_count = EXCLUDED.row_count,"
            " amount_total = EXCLUDED.amount_total, matches_source = EXCLUDED.matches_source",
            (
                run_id,
                r.entity,
                r.silver_rows,
                r.silver_total,
                run_id,
                r.entity,
                r.gold_rows,
                r.gold_total,
                r.matches,
            ),
        )


def _run_step(
    conn: psycopg.Connection[Any], stem: str, table: str, params: dict[str, Any]
) -> FactStep:
    path = FACTS_DIR / f"{stem}.sql"
    cur = conn.execute(sql.SQL(path.read_text(encoding="utf-8")), params)
    if stem == "020_inferred_accounts":
        rows = len(cur.fetchall())
    elif stem in _SETUP:
        rows = int(_scalar(conn, sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(table))))
    else:
        rows = max(cur.rowcount, 0)
    return FactStep(step=stem, table=table, rows=rows)


class FactsCheckError(QualityThresholdError):
    """A gold check failed (missing rate or no reconciliation); ``result`` holds what ran."""

    def __init__(self, message: str, result: FactsResult) -> None:
        super().__init__(message)
        self.result = result


def refresh_facts(
    conn: psycopg.Connection[Any],
    run_id: int,
    *,
    as_of: date | None = None,
    start_no: int = 1,
    entity_suffix: str = "",
) -> FactsResult:
    """Bring the facts up to date with silver inside the caller's transaction.

    Opens no ``ctl.run``: ``build_facts`` wraps it in its own run, and the engine calls it under
    the engine's run (``start_no`` after the engine's steps). A failed check raises
    :class:`FactsCheckError` before ``gold.facts_state`` moves, so the caller's rollback leaves
    gold as it was. ``entity_suffix`` keeps the gold reconciliation rows apart from silver's
    rows of the same entity when both share one run.
    """
    ensure_gold_facts(conn)
    stamp_dimension_runs(conn, run_id)
    since = _state(conn)
    clock = _clock(conn, as_of)
    high = _silver_high_water(conn)
    result = FactsResult(run_id=run_id, clock=clock, since=since, silver_run_id=high)
    params = {"run_id": run_id, "since": since, "clock": clock}
    _ensure_dates(conn, run_id, clock)
    for n, (stem, table) in enumerate(_STEPS, start=start_no):
        step = _run_step(conn, stem, table, params)
        result.steps.append(step)
        _log_step(conn, run_id, n, f"gold:{stem}", table, step.rows, f"rows {step.rows}")
        if stem == _CHECK_AFTER:
            gaps = missing_rates(conn, clock)
            if gaps:
                raise FactsCheckError(
                    "no CZK rate in silver.fx_rate_daily for "
                    + ", ".join(d.isoformat() for d in gaps)
                    + " (run `engine fx bootstrap` first)",
                    result,
                )
    result.reconciliation = [
        Reconciliation(
            r.entity + entity_suffix, r.silver_rows, r.silver_total, r.gold_rows, r.gold_total
        )
        for r in reconcile(conn, clock)
    ]
    bad = [r for r in result.reconciliation if not r.matches]
    if bad:
        raise FactsCheckError(
            "gold does not reconcile with silver: "
            + "; ".join(
                f"{r.entity} silver {r.silver_rows}/{r.silver_total}"
                f" gold {r.gold_rows}/{r.gold_total}"
                for r in bad
            ),
            result,
        )
    _write_reconciliation(conn, run_id, result.reconciliation)
    conn.execute(
        "INSERT INTO gold.facts_state (target, silver_run_id, snapshot_through,"
        " last_gold_run_id, updated_at) VALUES (%s, %s, %s, %s, now())"
        " ON CONFLICT (target) DO UPDATE SET silver_run_id = EXCLUDED.silver_run_id,"
        " snapshot_through = EXCLUDED.snapshot_through,"
        " last_gold_run_id = EXCLUDED.last_gold_run_id, updated_at = now()",
        (STATE_TARGET, max(high, since), clock, run_id),
    )
    result.return_code = ReturnCode.SUCCESS if result.changed else ReturnCode.NO_NEW_DATA
    return result


def analyze_facts(conn: psycopg.Connection[Any]) -> None:
    """ANALYZE the fact tables (outside any transaction block is not required, but cheap)."""
    for table in FACT_TABLES:
        conn.execute(sql.SQL("ANALYZE {}").format(sql.SQL(table)))


def build_facts(loaded: LoadedConfig, *, dsn: str, as_of: date | None = None) -> FactsResult:
    """Bring the P1 facts up to date with silver in one transaction and one ``ctl.run``."""
    with psycopg.connect(dsn) as conn:
        apply(conn, loaded)
        with conn.transaction():
            ensure_gold_facts(conn)
            since = _state(conn)
            clock = _clock(conn, as_of)
            run_id = _open_run(conn, loaded, {"step": "gold_facts", "since": since, "clock": clock})
        try:
            with conn.transaction():
                result = refresh_facts(conn, run_id, as_of=clock)
                _close_run(conn, run_id, result.return_code, result.changed)
        except FactsCheckError as exc:
            log.error("gold facts stopped: %s", exc)
            result = exc.result
            result.return_code = ReturnCode.QUALITY_THRESHOLD_BREACHED
            with conn.transaction():
                if result.reconciliation:
                    _write_reconciliation(conn, run_id, result.reconciliation)
                _log_step(
                    conn,
                    run_id,
                    len(_STEPS) + 1,
                    "gold:check",
                    None,
                    0,
                    str(exc)[:2000],
                    ReturnCode.QUALITY_THRESHOLD_BREACHED,
                )
                _close_run(conn, run_id, ReturnCode.QUALITY_THRESHOLD_BREACHED, 0)
            return result
        except Exception:
            with conn.transaction():
                _close_run(conn, run_id, ReturnCode.FAILURE, 0)
            raise
        conn.autocommit = True
        analyze_facts(conn)
    for s in result.steps:
        log.info("gold facts %s: %s rows", s.step, s.rows)
    return result


def facts_sql_files() -> list[Path]:
    """The step files in run order (for docs and tests)."""
    return [FACTS_DIR / f"{stem}.sql" for stem, _ in _STEPS]
