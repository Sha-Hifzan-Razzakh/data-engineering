from datetime import UTC, datetime, timedelta

from e1.catalog.columns import table
from e1.recovery import restore
from tests.e1.recovery.fakes import FakeRunner

BACKUP_END = datetime(2026, 12, 10, 22, 30, tzinfo=UTC)
START = datetime(2026, 12, 11, 4, 0, tzinfo=UTC)
REF = restore.BackupRef("backup.gold__fact_transaction__20261211", 1000, BACKUP_END)


def _eval(**overrides: object) -> restore.DrillResult:
    args: dict[str, object] = dict(
        table_full_name="gold.fact_transaction",
        backup=REF,
        started_at=START,
        ended_at=START + timedelta(minutes=12),
        restored_rows=1000,
        restored_checksum=99,
        clone_checksum=99,
    )
    args.update(overrides)
    return restore.evaluate(**args)  # type: ignore[arg-type]


def test_clean_drill_passes() -> None:
    r = _eval()
    assert r.passed and r.duration_minutes == 12 and r.rpo_minutes == 330 and r.notes is None


def test_row_mismatch_is_flagged() -> None:
    r = _eval(restored_rows=998)
    assert (
        not r.passed and not r.row_counts_match and "rows 998 != backup log 1000" in (r.notes or "")
    )


def test_checksum_mismatch_is_flagged() -> None:
    r = _eval(restored_checksum=100)
    assert not r.checksum_match and "checksum" in (r.notes or "")


def test_rto_and_rpo_breaches_are_flagged() -> None:
    slow = _eval(ended_at=START + timedelta(hours=5))
    assert not slow.rto_met and "RTO is 240" in (slow.notes or "")
    stale = _eval(
        started_at=BACKUP_END + timedelta(hours=30),
        ended_at=BACKUP_END + timedelta(hours=30, minutes=5),
    )
    assert not stale.rpo_met and "RPO is 1440" in (stale.notes or "")


def test_checksum_sql_covers_every_catalog_column() -> None:
    t = table("gold.fact_transaction")
    sql = restore.checksum_sql(t, "e1_bank_dev.drill.gold__fact_transaction")
    for c in t.columns:
        assert f"`{c.name}`" in sql
    assert sql.startswith("SELECT COUNT(*), COALESCE(SUM(CAST(xxhash64(")


def test_run_drill_restores_logs_and_cleans_up() -> None:
    clock_values = iter([START, START + timedelta(minutes=7)])

    def respond(sql: str) -> list[tuple[object, ...]]:
        if "gov.backup_log" in sql:
            return [(REF.clone_table, 1000, BACKUP_END.replace(tzinfo=None))]
        return [(1000, 555)]

    runner = FakeRunner(respond)
    result = restore.run_drill(
        runner, "e1_bank_dev", "gold.fact_transaction", clock=lambda: next(clock_values)
    )
    assert result.passed and result.duration_minutes == 7
    assert runner.executed[0] == (
        "CREATE OR REPLACE TABLE e1_bank_dev.drill.gold__fact_transaction "
        "DEEP CLONE e1_bank_dev.backup.gold__fact_transaction__20261211"
    )
    assert runner.executed[1].startswith("INSERT INTO e1_bank_dev.gov.restore_drill")
    assert runner.executed[-1] == "DROP TABLE IF EXISTS e1_bank_dev.drill.gold__fact_transaction"
