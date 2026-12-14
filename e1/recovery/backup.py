"""Nightly deep clones of every gold table into the ``backup`` schema (ADR-044, RPO 24 h).

Clone names carry the business day: ``backup.gold__fact_transaction__20261211``.
A rerun on the same day replaces that day's clone, so the job is idempotent.
Clones older than ``keep_days`` are dropped.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

from e1.catalog.columns import TABLES
from e1.catalog.model import Table
from e1.recovery.gov_tables import BACKUP_LOG
from e1.recovery.sql import SqlRunner, fqn, ident, sql_literal

BACKUP_SCHEMA = "backup"
DEFAULT_KEEP_DAYS = 7
_CLONE_NAME = re.compile(r"^(?P<schema>[a-z0-9]+)__(?P<table>[a-z0-9_]+)__(?P<day>\d{8})$")

Clock = Callable[[], datetime]


def _utcnow() -> datetime:
    return datetime.now(UTC)


def gold_tables(tables: Iterable[Table] = TABLES) -> tuple[Table, ...]:
    """Tables the nightly backup covers: every gold table in the catalog."""
    return tuple(t for t in tables if t.schema == "gold")


def clone_name(table: Table, day: date) -> str:
    """Name of the clone of ``table`` for business day ``day`` (no catalog or schema)."""
    return f"{ident(table.schema)}__{ident(table.name)}__{day:%Y%m%d}"


@dataclass(frozen=True)
class BackupStep:
    table: Table
    source: str
    target: str
    clone_sql: str


def plan_backup(catalog: str, day: date, tables: Iterable[Table] | None = None) -> list[BackupStep]:
    """One deep-clone statement per gold table for ``day``."""
    steps = []
    for t in tables if tables is not None else gold_tables():
        source = fqn(catalog, t.schema, t.name)
        target = fqn(catalog, BACKUP_SCHEMA, clone_name(t, day))
        steps.append(
            BackupStep(t, source, target, f"CREATE OR REPLACE TABLE {target} DEEP CLONE {source}")
        )
    return steps


@dataclass(frozen=True)
class BackupLogRow:
    backup_id: int
    table_full_name: str
    clone_table: str
    source_version: int
    rows: int
    bytes: int
    started_at: datetime
    ended_at: datetime
    status: str
    error: str | None = None

    def insert_sql(self, catalog: str) -> str:
        values = [getattr(self, c) for c in BACKUP_LOG.column_names]
        rendered = ", ".join(
            f"TIMESTAMP'{v:%Y-%m-%d %H:%M:%S}'" if isinstance(v, datetime) else sql_literal(v)
            for v in values
        )
        cols = BACKUP_LOG.column_list
        return f"INSERT INTO {fqn(catalog, 'gov', 'backup_log')} ({cols}) VALUES ({rendered})"


def _first_int(rows: Sequence[Sequence[object]], default: int = 0) -> int:
    if rows and rows[0] and isinstance(rows[0][0], int | float):
        return int(rows[0][0])
    return default


def run_backup(
    runner: SqlRunner,
    catalog: str,
    day: date,
    *,
    tables: Iterable[Table] | None = None,
    clock: Clock = _utcnow,
) -> list[BackupLogRow]:
    """Clone every gold table, log each clone, and raise if any clone failed."""
    rows: list[BackupLogRow] = []
    for ordinal, step in enumerate(plan_backup(catalog, day, tables), start=1):
        started = clock()
        backup_id = int(f"{day:%Y%m%d}") * 1000 + ordinal
        try:
            version = _first_int(runner.query(f"DESCRIBE HISTORY {step.source} LIMIT 1"))
            # Clone metrics come back as a row; the first column is source_table_size
            # (confirm on first run against the workspace).
            size = _first_int(runner.query(step.clone_sql))
            count = _first_int(runner.query(f"SELECT COUNT(*) FROM {step.target}"))
            row = BackupLogRow(
                backup_id,
                step.table.fqn,
                f"{BACKUP_SCHEMA}.{step.target.rsplit('.', 1)[1]}",
                version,
                count,
                size,
                started,
                clock(),
                "ok",
            )
        except Exception as exc:
            row = BackupLogRow(
                backup_id,
                step.table.fqn,
                f"{BACKUP_SCHEMA}.{step.target.rsplit('.', 1)[1]}",
                -1,
                0,
                0,
                started,
                clock(),
                "failed",
                str(exc)[:1000],
            )
        runner.execute(row.insert_sql(catalog))
        rows.append(row)
    failed = [r.table_full_name for r in rows if r.status != "ok"]
    if failed:
        raise RuntimeError(f"backup failed for: {', '.join(failed)}")
    return rows


def expired_clones(
    names: Iterable[str], today: date, keep_days: int = DEFAULT_KEEP_DAYS
) -> list[str]:
    """Clone names whose business day is older than ``keep_days`` before ``today``.

    Names that don't follow the clone pattern are never returned, so hand-made tables in
    the backup schema are safe.
    """
    if keep_days < 1:
        raise ValueError("keep_days must be at least 1")
    oldest_kept = today - timedelta(days=keep_days - 1)
    expired = []
    for name in names:
        m = _CLONE_NAME.fullmatch(name)
        if not m:
            continue
        day = datetime.strptime(m.group("day"), "%Y%m%d").date()
        if day < oldest_kept:
            expired.append(name)
    return sorted(expired)


def prune_backups(
    runner: SqlRunner, catalog: str, today: date, keep_days: int = DEFAULT_KEEP_DAYS
) -> list[str]:
    """Drop expired clones; returns the names dropped."""
    listing = runner.query(f"SHOW TABLES IN {ident(catalog)}.{BACKUP_SCHEMA}")
    # SHOW TABLES returns (database, tableName, isTemporary).
    names = [str(r[1]) for r in listing if len(r) > 1]
    dropped = expired_clones(names, today, keep_days)
    for name in dropped:
        runner.execute(f"DROP TABLE IF EXISTS {fqn(catalog, BACKUP_SCHEMA, name)}")
    return dropped
