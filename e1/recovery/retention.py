"""Retention purges by class (P6 governance register, R1-R3).

- R1: 30 days, by ``_ingested_at``; delete then VACUUM.
- R2: 3 years from the business date; delete then VACUUM, keeping 7 days of time travel.
- R3: life of the project; no purge.

Each table's business date comes from ``BUSINESS_DATE`` below. R2 tables with no business
date (reference rows such as accounts and clients) are listed in ``EXEMPT`` with the reason,
so every catalog table is accounted for. Runs are dry by default: they count what would go.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Literal

from e1.catalog.columns import TABLES
from e1.catalog.model import Table
from e1.recovery.gov_tables import RETENTION_RUN
from e1.recovery.sql import SqlRunner, column, fqn, sql_literal

DateKind = Literal["date", "date_sk", "month", "timestamp"]
VACUUM_RETAIN_HOURS = 168  # 7 days of time travel


@dataclass(frozen=True)
class BusinessDate:
    column: str
    kind: DateKind
    extra_predicate: str | None = None  # only rows that may go, e.g. finished loans


BUSINESS_DATE: dict[str, BusinessDate] = {
    "silver.transaction": BusinessDate("trans_date", "date"),
    "silver.loan": BusinessDate("maturity_date", "date", "is_finished"),
    "gold.fact_transaction": BusinessDate("date_sk", "date_sk"),
    "gold.fact_account_balance_daily": BusinessDate("date_sk", "date_sk"),
    "gold.fact_loan": BusinessDate("maturity_date_sk", "date_sk", "finished_date_sk IS NOT NULL"),
    "gold.agg_account_month": BusinessDate("month_start", "month"),
}

EXEMPT: dict[str, str] = {
    "silver.account": "Reference row kept while the account exists.",
    "silver.client": "Reference row kept while the client holds an account.",
    "silver.disposition": "Links clients to accounts; kept with the account.",
    "silver.card": "Kept while the card's account exists.",
    "silver.standing_order": "No business date; kept with the account.",
    "gold.dim_client": "Dimension; kept while facts reference it.",
    "gold.dim_account": "Dimension; kept while facts reference it.",
}

Clock = Callable[[], datetime]


def _utcnow() -> datetime:
    return datetime.now(UTC)


def _years_before(day: date, years: int) -> date:
    try:
        return day.replace(year=day.year - years)
    except ValueError:  # 29 February in a non-leap target year
        return day.replace(year=day.year - years, day=28)


def cutoff_for(retention_class: str, today: date) -> date | None:
    """First date that is kept; rows strictly before it are purged. None means no purge."""
    if retention_class == "R1":
        return today - timedelta(days=30)
    if retention_class == "R2":
        return _years_before(today, 3)
    if retention_class == "R3":
        return None
    raise ValueError(f"unknown retention class {retention_class!r}")


def predicate(bd: BusinessDate, cutoff: date) -> str:
    """SQL predicate selecting rows older than ``cutoff``."""
    col = column(bd.column)
    if bd.kind == "date":
        base = f"{col} < DATE'{cutoff:%Y-%m-%d}'"
    elif bd.kind == "date_sk":
        base = f"{col} < {cutoff:%Y%m%d}"
    elif bd.kind == "month":
        base = f"{col} < DATE'{cutoff.replace(day=1):%Y-%m-%d}'"
    else:
        base = f"{col} < TIMESTAMP'{cutoff:%Y-%m-%d} 00:00:00'"
    return f"{base} AND ({bd.extra_predicate})" if bd.extra_predicate else base


@dataclass(frozen=True)
class RetentionStep:
    table: Table
    retention_class: str
    cutoff: date | None
    count_sql: str | None
    delete_sql: str | None
    vacuum_sql: str | None
    reason: str


def plan_retention(
    catalog: str, today: date, tables: Iterable[Table] = TABLES
) -> list[RetentionStep]:
    """One step per catalog table: what would be purged, or why nothing is."""
    steps = []
    for t in tables:
        name = fqn(catalog, t.schema, t.name)
        cutoff = cutoff_for(t.retention, today)
        if cutoff is None:
            steps.append(RetentionStep(t, t.retention, None, None, None, None, "R3: no purge."))
            continue
        if t.retention == "R1":
            bd: BusinessDate | None = BusinessDate("_ingested_at", "timestamp")
        else:
            bd = BUSINESS_DATE.get(t.fqn)
        if bd is None:
            reason = EXEMPT.get(t.fqn)
            if reason is None:
                raise ValueError(f"{t.fqn} is {t.retention} but has no business date or exemption")
            steps.append(RetentionStep(t, t.retention, None, None, None, None, reason))
            continue
        where = predicate(bd, cutoff)
        steps.append(
            RetentionStep(
                t,
                t.retention,
                cutoff,
                f"SELECT COUNT(*) FROM {name} WHERE {where}",
                f"DELETE FROM {name} WHERE {where}",
                f"VACUUM {name} RETAIN {VACUUM_RETAIN_HOURS} HOURS",
                f"{t.retention}: rows before {cutoff:%Y-%m-%d} by {bd.column}.",
            )
        )
    return steps


@dataclass(frozen=True)
class RetentionResult:
    run_id: int
    table_full_name: str
    retention_class: str
    cutoff_date: date | None
    rows_deleted: int
    vacuumed: bool
    dry_run: bool
    ran_at: datetime

    def insert_sql(self, catalog: str) -> str:
        rendered = []
        for c in RETENTION_RUN.column_names:
            v = getattr(self, c)
            if isinstance(v, datetime):
                rendered.append(f"TIMESTAMP'{v:%Y-%m-%d %H:%M:%S}'")
            elif isinstance(v, date):
                rendered.append(f"DATE'{v:%Y-%m-%d}'")
            else:
                rendered.append(sql_literal(v))
        cols = RETENTION_RUN.column_list
        target = fqn(catalog, "gov", "retention_run")
        return f"INSERT INTO {target} ({cols}) VALUES ({', '.join(rendered)})"


def run_retention(
    runner: SqlRunner,
    catalog: str,
    today: date,
    *,
    dry_run: bool = True,
    tables: Iterable[Table] = TABLES,
    clock: Clock = _utcnow,
    log: bool = True,
) -> list[RetentionResult]:
    """Count, and unless ``dry_run``, delete and VACUUM expired rows; log one row per table."""
    started = clock()
    run_id = int(f"{started:%Y%m%d%H%M}")
    results = []
    for step in plan_retention(catalog, today, tables):
        count = 0
        vacuumed = False
        if step.count_sql:
            rows = runner.query(step.count_sql)
            count = int(rows[0][0]) if rows and rows[0] else 0
            if not dry_run and count > 0 and step.delete_sql and step.vacuum_sql:
                runner.execute(step.delete_sql)
                runner.execute(step.vacuum_sql)
                vacuumed = True
        result = RetentionResult(
            run_id,
            step.table.fqn,
            step.retention_class,
            step.cutoff,
            count,
            vacuumed,
            dry_run,
            clock(),
        )
        if log:
            runner.execute(result.insert_sql(catalog))
        results.append(result)
    return results
