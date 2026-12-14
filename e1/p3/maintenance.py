"""Storage maintenance for the P3 treasury lakehouse (E1-PR-24).

Run step 6 of the P3 spec, plus the weekly clean-up and a restore helper:

1. :func:`apply_properties` sets the retention and file-size table properties. It reads the
   current properties first and only sets what differs, so it is safe to run every day.
2. :func:`optimize` compacts the partitions a run touched (``WHERE trade_date >= <first
   touched date>``) and Z-orders them by ``symbol`` (ADR-017). It records file count and
   size from ``DESCRIBE DETAIL`` before and after, as a :class:`MaintenanceRecord`.
3. :func:`vacuum` removes files no version needs any more. Retention below 168 hours
   (7 days, the ``delta.deletedFileRetentionDuration`` in the spec) is refused unless the
   caller passes ``allow_below_minimum``; :func:`vacuum_guard` holds that rule.
4. :func:`restore` rolls a table back with ``RESTORE TABLE ... TO VERSION AS OF`` or
   ``TIMESTAMP AS OF``. It is a dry run by default: it lists the history and the version
   it would restore to, and changes nothing.
5. :func:`record` appends the records to ``ctl.p3_maintenance``.

The SQL builders and rules are plain functions, tested in the main CI. The Spark functions
work on a table name (Databricks) or a path (local tests) through :class:`Target`.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, date, datetime
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:  # pyspark is an optional extra; import it only where it is used
    from pyspark.sql import SparkSession

    from e1.p3.silver import Target

MIN_RETENTION_HOURS = 168  # 7 days: delta.deletedFileRetentionDuration in the P3 columns tab
DEFAULT_RETENTION_HOURS = 168
TARGET_FILE_MB_LOW = 128  # P3 requirement: silver files 128-256 MB after compaction
TARGET_FILE_MB_HIGH = 256
ZORDER_COLUMNS: tuple[str, ...] = ("symbol",)
PARTITION_COLUMN = "trade_date"
RETENTION_CHECK_CONF = "spark.databricks.delta.retentionDurationCheck.enabled"
MAINTENANCE_COLUMNS: tuple[str, ...] = (
    "run_id",
    "table_name",
    "operation",
    "partition_filter",
    "files_before",
    "files_after",
    "bytes_before",
    "bytes_after",
    "retention_hours",
    "status",
    "detail",
    "started_at",
    "ended_at",
)

# Retention properties from the P3 columns tab. Open-source Delta accepts these.
RETENTION_PROPERTIES: Mapping[str, str] = {
    "delta.deletedFileRetentionDuration": "interval 7 days",
    "delta.logRetentionDuration": "interval 30 days",
}
# File-size properties only Databricks understands. Open-source Delta rejects unknown
# ``delta.`` keys, so these are applied only when ``databricks=True``.
DATABRICKS_FILE_PROPERTIES: Mapping[str, str] = {
    "delta.targetFileSize": "128mb",
    "delta.autoOptimize.optimizeWrite": "true",
    "delta.autoOptimize.autoCompact": "false",  # OPTIMIZE runs as its own step instead
}


# ---------------------------------------------------------------------------------------
# Pure rules and SQL builders (no Spark)
# ---------------------------------------------------------------------------------------


@dataclass(frozen=True)
class FileStats:
    """File count and total size of a Delta table, from ``DESCRIBE DETAIL``."""

    num_files: int
    size_bytes: int

    @property
    def avg_file_mb(self) -> float:
        return 0.0 if self.num_files == 0 else self.size_bytes / self.num_files / 1024**2


@dataclass
class MaintenanceRecord:
    """One row of ``ctl.p3_maintenance``."""

    run_id: int
    table_name: str
    operation: str  # SET_PROPERTIES | OPTIMIZE | VACUUM | RESTORE
    partition_filter: str | None = None
    files_before: int | None = None
    files_after: int | None = None
    bytes_before: int | None = None
    bytes_after: int | None = None
    retention_hours: int | None = None
    status: str = "succeeded"  # succeeded | failed | dry_run | skipped
    detail: str | None = None
    started_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    ended_at: datetime | None = None

    def as_row(self) -> tuple[Any, ...]:
        values = asdict(self)
        return tuple(values[c] for c in MAINTENANCE_COLUMNS)


@dataclass(frozen=True)
class HistoryEntry:
    version: int
    timestamp: datetime
    operation: str


def vacuum_guard(retention_hours: int, *, allow_below_minimum: bool = False) -> int:
    """Return the retention to use, or raise if it would break time travel.

    Retention below 168 hours deletes files a 7-day time-travel query may still need, and
    can corrupt a concurrent reader, so it needs an explicit ``allow_below_minimum``.
    """
    if retention_hours < 0:
        raise ValueError("retention_hours must be zero or more")
    if retention_hours < MIN_RETENTION_HOURS and not allow_below_minimum:
        raise ValueError(
            f"VACUUM retention {retention_hours}h is below the {MIN_RETENTION_HOURS}h minimum; "
            "pass allow_below_minimum only for a deliberate, supervised clean-up"
        )
    return retention_hours


def table_identifier(name: str | None = None, path: str | None = None) -> str:
    """SQL identifier for a table name, or ``delta.`<path>``` for a path."""
    if (name is None) == (path is None):
        raise ValueError("give exactly one of name or path")
    if name is not None:
        if not re.fullmatch(r"[A-Za-z0-9_]+(\.[A-Za-z0-9_]+){0,2}", name):
            raise ValueError(f"unsafe table name: {name!r}")
        return name
    assert path is not None
    if "`" in path:
        raise ValueError("path may not contain a backtick")
    return f"delta.`{path}`"


def partition_filter(since: date | None, column: str = PARTITION_COLUMN) -> str | None:
    """``trade_date >= 'YYYY-MM-DD'`` for the first touched date, or None for the whole table."""
    if since is None:
        return None
    return f"{column} >= '{since.isoformat()}'"


def optimize_sql(
    identifier: str, *, since: date | None = None, zorder: Sequence[str] = ZORDER_COLUMNS
) -> str:
    """``OPTIMIZE <t> [WHERE trade_date >= ...] [ZORDER BY (...)]``.

    The WHERE clause may only name partition columns, so compaction stays inside the
    touched partitions and leaves older ones alone.
    """
    sql = f"OPTIMIZE {identifier}"
    where = partition_filter(since)
    if where:
        sql += f" WHERE {where}"
    for column in zorder:
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", column):
            raise ValueError(f"unsafe Z-order column: {column!r}")
    if zorder:
        sql += f" ZORDER BY ({', '.join(zorder)})"
    return sql


def vacuum_sql(identifier: str, retention_hours: int, *, allow_below_minimum: bool = False) -> str:
    hours = vacuum_guard(retention_hours, allow_below_minimum=allow_below_minimum)
    return f"VACUUM {identifier} RETAIN {hours} HOURS"


def desired_properties(*, databricks: bool) -> dict[str, str]:
    props = dict(RETENTION_PROPERTIES)
    if databricks:
        props.update(DATABRICKS_FILE_PROPERTIES)
    return props


def properties_to_change(current: Mapping[str, str], desired: Mapping[str, str]) -> dict[str, str]:
    """The desired properties that are missing or differ (compared case-insensitively)."""
    return {
        k: v
        for k, v in desired.items()
        if str(current.get(k, "")).strip().lower() != str(v).strip().lower()
    }


def set_properties_sql(identifier: str, props: Mapping[str, str]) -> str | None:
    if not props:
        return None
    for key, value in props.items():
        if "'" in key or "'" in value:
            raise ValueError("property keys and values may not contain quotes")
    body = ", ".join(f"'{k}' = '{v}'" for k, v in sorted(props.items()))
    return f"ALTER TABLE {identifier} SET TBLPROPERTIES ({body})"


def restore_sql(
    identifier: str, *, version: int | None = None, timestamp: datetime | str | None = None
) -> str:
    """``RESTORE TABLE <t> TO VERSION AS OF n`` or ``TO TIMESTAMP AS OF '...'``."""
    if (version is None) == (timestamp is None):
        raise ValueError("give exactly one of version or timestamp")
    if version is not None:
        if version < 0:
            raise ValueError("version must be zero or more")
        return f"RESTORE TABLE {identifier} TO VERSION AS OF {version}"
    ts = timestamp.isoformat(sep=" ") if isinstance(timestamp, datetime) else str(timestamp)
    if "'" in ts:
        raise ValueError("timestamp may not contain quotes")
    return f"RESTORE TABLE {identifier} TO TIMESTAMP AS OF '{ts}'"


def parse_detail(detail: Mapping[str, Any]) -> FileStats:
    """File stats from one ``DESCRIBE DETAIL`` row (``numFiles``, ``sizeInBytes``)."""
    return FileStats(
        num_files=int(detail.get("numFiles") or 0),
        size_bytes=int(detail.get("sizeInBytes") or 0),
    )


def within_target(stats: FileStats) -> bool:
    """True when the average file is inside the 128-256 MB target.

    Small tables can't reach 128 MB per file; a table under 128 MB in total passes when it
    is a single file per partition or less.
    """
    if stats.num_files == 0:
        return True
    avg = stats.avg_file_mb
    if stats.size_bytes < TARGET_FILE_MB_LOW * 1024**2:
        return stats.num_files <= 1
    return TARGET_FILE_MB_LOW <= avg <= TARGET_FILE_MB_HIGH


def restore_target_version(history: Sequence[HistoryEntry], steps_back: int = 1) -> int:
    """The version ``steps_back`` commits before the latest one."""
    if steps_back < 1:
        raise ValueError("steps_back must be 1 or more")
    versions = sorted({h.version for h in history}, reverse=True)
    if len(versions) <= steps_back:
        raise ValueError(f"table has {len(versions)} version(s); cannot go back {steps_back}")
    return versions[steps_back]


# ---------------------------------------------------------------------------------------
# Spark operations
# ---------------------------------------------------------------------------------------


def identifier_for(target: Target) -> str:
    return table_identifier(target.name, target.path)


def file_stats(spark: SparkSession, target: Target) -> FileStats:
    row = spark.sql(f"DESCRIBE DETAIL {identifier_for(target)}").collect()[0]
    return parse_detail(row.asDict())


def current_properties(spark: SparkSession, target: Target) -> dict[str, str]:
    row = spark.sql(f"DESCRIBE DETAIL {identifier_for(target)}").collect()[0]
    props = row.asDict().get("properties") or {}
    return {str(k): str(v) for k, v in dict(props).items()}


def apply_properties(
    spark: SparkSession,
    target: Target,
    *,
    run_id: int,
    databricks: bool = True,
    extra: Mapping[str, str] | None = None,
) -> MaintenanceRecord:
    """Set the desired table properties; a second call with the same inputs changes nothing."""
    desired = desired_properties(databricks=databricks)
    desired.update(extra or {})
    change = properties_to_change(current_properties(spark, target), desired)
    rec = MaintenanceRecord(
        run_id=run_id, table_name=identifier_for(target), operation="SET_PROPERTIES"
    )
    sql = set_properties_sql(identifier_for(target), change)
    if sql is None:
        rec.status, rec.detail = "skipped", "properties already set"
    else:
        spark.sql(sql)
        rec.detail = ", ".join(sorted(change))
    rec.ended_at = datetime.now(UTC)
    return rec


def optimize(
    spark: SparkSession,
    target: Target,
    *,
    run_id: int,
    since: date | None = None,
    zorder: Sequence[str] = ZORDER_COLUMNS,
) -> MaintenanceRecord:
    """Compact (and Z-order) the partitions from ``since`` on; record before/after stats."""
    ident = identifier_for(target)
    rec = MaintenanceRecord(
        run_id=run_id,
        table_name=ident,
        operation="OPTIMIZE",
        partition_filter=partition_filter(since),
    )
    before = file_stats(spark, target)
    rec.files_before, rec.bytes_before = before.num_files, before.size_bytes
    try:
        spark.sql(optimize_sql(ident, since=since, zorder=zorder))
    except Exception as exc:  # recorded, then re-raised for the task to fail
        rec.status, rec.detail, rec.ended_at = "failed", str(exc)[:500], datetime.now(UTC)
        raise
    after = file_stats(spark, target)
    rec.files_after, rec.bytes_after = after.num_files, after.size_bytes
    rec.detail = f"avg_file_mb={after.avg_file_mb:.1f} within_target={within_target(after)}"
    rec.ended_at = datetime.now(UTC)
    return rec


def vacuum(
    spark: SparkSession,
    target: Target,
    *,
    run_id: int,
    retention_hours: int = DEFAULT_RETENTION_HOURS,
    allow_below_minimum: bool = False,
) -> MaintenanceRecord:
    """VACUUM with the guard; Delta's own retention check is relaxed only when allowed."""
    ident = identifier_for(target)
    sql = vacuum_sql(ident, retention_hours, allow_below_minimum=allow_below_minimum)
    rec = MaintenanceRecord(
        run_id=run_id, table_name=ident, operation="VACUUM", retention_hours=retention_hours
    )
    before = file_stats(spark, target)
    rec.files_before, rec.bytes_before = before.num_files, before.size_bytes
    relax = retention_hours < MIN_RETENTION_HOURS
    previous = spark.conf.get(RETENTION_CHECK_CONF, "true") if relax else None
    try:
        if relax:
            spark.conf.set(RETENTION_CHECK_CONF, "false")
        spark.sql(sql)
    finally:
        if relax and previous is not None:
            spark.conf.set(RETENTION_CHECK_CONF, previous)
    after = file_stats(spark, target)
    rec.files_after, rec.bytes_after = after.num_files, after.size_bytes
    rec.ended_at = datetime.now(UTC)
    return rec


def history(spark: SparkSession, target: Target, limit: int = 20) -> list[HistoryEntry]:
    rows = spark.sql(f"DESCRIBE HISTORY {identifier_for(target)} LIMIT {int(limit)}").collect()
    return [
        HistoryEntry(
            version=int(r["version"]), timestamp=r["timestamp"], operation=str(r["operation"])
        )
        for r in rows
    ]


def restore(
    spark: SparkSession,
    target: Target,
    *,
    run_id: int,
    version: int | None = None,
    timestamp: datetime | str | None = None,
    steps_back: int | None = None,
    execute: bool = False,
) -> tuple[MaintenanceRecord, list[HistoryEntry]]:
    """Restore a table to an earlier version; a dry run unless ``execute`` is True.

    Give ``version``, ``timestamp`` or ``steps_back`` (commits before the latest). The dry
    run returns the history and the statement it would run, and changes nothing.
    """
    hist = history(spark, target)
    if steps_back is not None:
        if version is not None or timestamp is not None:
            raise ValueError("give steps_back alone")
        version = restore_target_version(hist, steps_back)
    sql = restore_sql(identifier_for(target), version=version, timestamp=timestamp)
    rec = MaintenanceRecord(run_id=run_id, table_name=identifier_for(target), operation="RESTORE")
    rec.detail = sql
    if execute:
        spark.sql(sql)
    else:
        rec.status = "dry_run"
    rec.ended_at = datetime.now(UTC)
    return rec, hist


def record(spark: SparkSession, records: Iterable[MaintenanceRecord], target: Target) -> int:
    """Append the records to ``ctl.p3_maintenance`` (or a Delta path in tests)."""
    from pyspark.sql.types import (
        IntegerType,
        LongType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    schema = StructType(
        [
            StructField("run_id", LongType(), False),
            StructField("table_name", StringType(), False),
            StructField("operation", StringType(), False),
            StructField("partition_filter", StringType(), True),
            StructField("files_before", LongType(), True),
            StructField("files_after", LongType(), True),
            StructField("bytes_before", LongType(), True),
            StructField("bytes_after", LongType(), True),
            StructField("retention_hours", IntegerType(), True),
            StructField("status", StringType(), False),
            StructField("detail", StringType(), True),
            StructField("started_at", TimestampType(), False),
            StructField("ended_at", TimestampType(), True),
        ]
    )
    rows = [r.as_row() for r in records]
    if not rows:
        return 0
    df = spark.createDataFrame(rows, schema)
    writer = df.write.format("delta").mode("append")
    if target.name:
        writer.saveAsTable(target.name)
    else:
        writer.save(str(target.path))
    return len(rows)
