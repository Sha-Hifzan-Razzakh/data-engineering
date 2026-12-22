"""Restore drills: restore a gold table from its latest clone, verify it, and time it.

Targets come from the P6 tab: RPO 24 hours (age of the newest backup) and RTO 4 hours
(time to restore). Each drill restores into the ``drill`` schema, compares row counts with
``gov.backup_log`` and a content checksum with the clone, writes ``gov.restore_drill`` and
drops the scratch table.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime

from e1.catalog.columns import table as catalog_table
from e1.catalog.model import Table
from e1.recovery.gov_tables import RESTORE_DRILL
from e1.recovery.sql import SqlRunner, column, fqn, sql_literal

RTO_MINUTES = 240
RPO_MINUTES = 24 * 60
DRILL_SCHEMA = "drill"

Clock = Callable[[], datetime]


def _utcnow() -> datetime:
    return datetime.now(UTC)


def checksum_sql(table: Table, full_name: str) -> str:
    """Row count plus an order-independent content checksum over every catalog column."""
    cols = ", ".join(column(c.name) for c in table.columns)
    return (
        f"SELECT COUNT(*), COALESCE(SUM(CAST(xxhash64({cols}) AS DECIMAL(38,0))), 0) "
        f"FROM {full_name}"
    )


@dataclass(frozen=True)
class BackupRef:
    clone_table: str  # schema.name inside the catalog, as logged
    rows: int
    ended_at: datetime


@dataclass(frozen=True)
class DrillResult:
    drill_id: int
    table_full_name: str
    clone_table: str
    started_at: datetime
    ended_at: datetime
    duration_minutes: int
    rpo_minutes: int
    rto_met: bool
    rpo_met: bool
    row_counts_match: bool
    checksum_match: bool
    notes: str | None

    @property
    def passed(self) -> bool:
        return self.rto_met and self.rpo_met and self.row_counts_match and self.checksum_match

    def insert_sql(self, catalog: str) -> str:
        rendered = []
        for c in RESTORE_DRILL.column_names:
            v = getattr(self, c)
            if isinstance(v, datetime):
                rendered.append(f"TIMESTAMP'{v:%Y-%m-%d %H:%M:%S}'")
            else:
                rendered.append(sql_literal(v))
        cols = RESTORE_DRILL.column_list
        target = fqn(catalog, "gov", "restore_drill")
        return f"INSERT INTO {target} ({cols}) VALUES ({', '.join(rendered)})"


def evaluate(
    *,
    table_full_name: str,
    backup: BackupRef,
    started_at: datetime,
    ended_at: datetime,
    restored_rows: int,
    restored_checksum: int,
    clone_checksum: int,
    rto_minutes: int = RTO_MINUTES,
    rpo_minutes: int = RPO_MINUTES,
) -> DrillResult:
    """Compare a restore with its backup and the targets. Pure: no SQL."""
    duration = max(0, round((ended_at - started_at).total_seconds() / 60))
    age = max(0, round((started_at - backup.ended_at).total_seconds() / 60))
    rows_ok = restored_rows == backup.rows
    checksum_ok = restored_checksum == clone_checksum
    notes = []
    if not rows_ok:
        notes.append(f"rows {restored_rows} != backup log {backup.rows}")
    if not checksum_ok:
        notes.append("checksum differs from the clone")
    if duration > rto_minutes:
        notes.append(f"restore took {duration} min, RTO is {rto_minutes}")
    if age > rpo_minutes:
        notes.append(f"backup is {age} min old, RPO is {rpo_minutes}")
    return DrillResult(
        drill_id=int(f"{started_at:%Y%m%d%H%M}"),
        table_full_name=table_full_name,
        clone_table=backup.clone_table,
        started_at=started_at,
        ended_at=ended_at,
        duration_minutes=duration,
        rpo_minutes=age,
        rto_met=duration <= rto_minutes,
        rpo_met=age <= rpo_minutes,
        row_counts_match=rows_ok,
        checksum_match=checksum_ok,
        notes="; ".join(notes) or None,
    )


def latest_backup(runner: SqlRunner, catalog: str, table_fqn: str) -> BackupRef:
    """Newest successful clone of ``table_fqn`` from ``gov.backup_log``."""
    log = fqn(catalog, "gov", "backup_log")
    rows = runner.query(
        f"SELECT clone_table, rows, ended_at FROM {log} "
        f"WHERE table_full_name = {sql_literal(table_fqn)} AND status = 'ok' "
        "ORDER BY ended_at DESC LIMIT 1"
    )
    if not rows:
        raise LookupError(f"no successful backup of {table_fqn} in {log}")
    clone, count, ended = rows[0][0], rows[0][1], rows[0][2]
    if not isinstance(ended, datetime):
        raise TypeError("backup_log.ended_at must come back as a datetime")
    if ended.tzinfo is None:
        ended = ended.replace(tzinfo=UTC)
    return BackupRef(str(clone), int(count), ended)


def run_drill(
    runner: SqlRunner,
    catalog: str,
    table_fqn: str,
    *,
    clock: Clock = _utcnow,
    keep_restored: bool = False,
) -> DrillResult:
    """Restore ``table_fqn`` from its latest clone into the drill schema and record the result."""
    t = catalog_table(table_fqn)
    backup = latest_backup(runner, catalog, table_fqn)
    clone_schema, clone_name = backup.clone_table.split(".", 1)
    clone_full = fqn(catalog, clone_schema, clone_name)
    restored_full = fqn(catalog, DRILL_SCHEMA, f"{t.schema}__{t.name}")

    started = clock()
    runner.execute(f"CREATE OR REPLACE TABLE {restored_full} DEEP CLONE {clone_full}")
    restored = runner.query(checksum_sql(t, restored_full))
    ended = clock()
    clone = runner.query(checksum_sql(t, clone_full))

    result = evaluate(
        table_full_name=table_fqn,
        backup=backup,
        started_at=started,
        ended_at=ended,
        restored_rows=int(restored[0][0]),
        restored_checksum=int(restored[0][1]),
        clone_checksum=int(clone[0][1]),
    )
    runner.execute(result.insert_sql(catalog))
    if not keep_restored:
        runner.execute(f"DROP TABLE IF EXISTS {restored_full}")
    return result
