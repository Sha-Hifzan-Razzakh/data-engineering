"""E1-PR-24 maintenance rules and SQL builders (no Spark)."""

from __future__ import annotations

from datetime import UTC, date, datetime

import pytest

from e1.p3 import maintenance as m

D = date(2024, 1, 2)


def test_vacuum_refuses_retention_below_168_hours_without_the_flag() -> None:
    with pytest.raises(ValueError, match="below the 168h minimum"):
        m.vacuum_guard(24)
    with pytest.raises(ValueError, match="below the 168h minimum"):
        m.vacuum_sql("e1_bank.silver.trade", 0)
    assert m.vacuum_guard(24, allow_below_minimum=True) == 24
    assert m.vacuum_guard(168) == 168
    with pytest.raises(ValueError):
        m.vacuum_guard(-1, allow_below_minimum=True)


def test_vacuum_sql() -> None:
    assert (
        m.vacuum_sql("e1_bank.silver.trade", 168) == "VACUUM e1_bank.silver.trade RETAIN 168 HOURS"
    )


def test_optimize_sql_limits_to_touched_partitions_and_zorders() -> None:
    assert m.optimize_sql("e1_bank.silver.trade", since=D) == (
        "OPTIMIZE e1_bank.silver.trade WHERE trade_date >= '2024-01-02' ZORDER BY (symbol)"
    )
    assert (
        m.optimize_sql("e1_bank.gold.dim_symbol", zorder=()) == "OPTIMIZE e1_bank.gold.dim_symbol"
    )
    with pytest.raises(ValueError):
        m.optimize_sql("t", zorder=("symbol; DROP TABLE x",))


def test_table_identifier() -> None:
    assert m.table_identifier(name="e1_bank.silver.trade") == "e1_bank.silver.trade"
    assert m.table_identifier(path="/tmp/t") == "delta.`/tmp/t`"
    for bad in ("x; drop", "a.b.c.d", "t`x"):
        with pytest.raises(ValueError):
            m.table_identifier(name=bad)
    with pytest.raises(ValueError):
        m.table_identifier(path="/tmp/`t")
    with pytest.raises(ValueError):
        m.table_identifier()


def test_properties_are_applied_only_when_they_differ() -> None:
    desired = m.desired_properties(databricks=False)
    assert desired == dict(m.RETENTION_PROPERTIES)
    assert "delta.targetFileSize" in m.desired_properties(databricks=True)
    current = {
        "delta.deletedFileRetentionDuration": "INTERVAL 7 DAYS",
        "delta.logRetentionDuration": "interval 14 days",
    }
    assert m.properties_to_change(current, desired) == {
        "delta.logRetentionDuration": "interval 30 days"
    }
    assert m.properties_to_change(desired, desired) == {}
    assert m.set_properties_sql("t", {}) is None
    assert m.set_properties_sql("t", {"delta.logRetentionDuration": "interval 30 days"}) == (
        "ALTER TABLE t SET TBLPROPERTIES ('delta.logRetentionDuration' = 'interval 30 days')"
    )


def test_restore_sql() -> None:
    assert m.restore_sql("t", version=3) == "RESTORE TABLE t TO VERSION AS OF 3"
    ts = datetime(2024, 1, 2, 3, 4, 5, tzinfo=UTC)
    assert m.restore_sql("t", timestamp=ts) == (
        "RESTORE TABLE t TO TIMESTAMP AS OF '2024-01-02 03:04:05+00:00'"
    )
    with pytest.raises(ValueError):
        m.restore_sql("t")
    with pytest.raises(ValueError):
        m.restore_sql("t", version=1, timestamp="2024-01-01")
    with pytest.raises(ValueError):
        m.restore_sql("t", version=-1)


def test_restore_target_version() -> None:
    hist = [m.HistoryEntry(v, datetime(2024, 1, 1, tzinfo=UTC), "WRITE") for v in (0, 1, 2)]
    assert m.restore_target_version(hist) == 1
    assert m.restore_target_version(hist, 2) == 0
    with pytest.raises(ValueError):
        m.restore_target_version(hist, 3)


def test_file_stats_and_target_band() -> None:
    stats = m.parse_detail({"numFiles": 4, "sizeInBytes": 4 * 200 * 1024**2})
    assert stats.num_files == 4 and round(stats.avg_file_mb) == 200
    assert m.within_target(stats)
    assert not m.within_target(m.FileStats(40, 40 * 10 * 1024**2))  # 400 MB in 10 MB files
    assert m.within_target(m.FileStats(1, 5 * 1024**2))  # small table, one file
    assert not m.within_target(m.FileStats(3, 5 * 1024**2))  # small table, still fragmented
    assert m.within_target(m.FileStats(0, 0))
    assert m.parse_detail({}) == m.FileStats(0, 0)


def test_record_row_order_matches_the_table() -> None:
    rec = m.MaintenanceRecord(run_id=1, table_name="t", operation="OPTIMIZE", files_before=3)
    row = rec.as_row()
    assert len(row) == len(m.MAINTENANCE_COLUMNS)
    assert row[m.MAINTENANCE_COLUMNS.index("files_before")] == 3
