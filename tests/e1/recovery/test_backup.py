from datetime import UTC, date, datetime

import pytest

from e1.catalog.columns import TABLES
from e1.recovery import backup
from tests.e1.recovery.fakes import FakeRunner

DAY = date(2026, 12, 11)


def test_backup_plan_covers_every_gold_table() -> None:
    steps = backup.plan_backup("e1_bank_dev", DAY)
    gold = [t.fqn for t in TABLES if t.schema == "gold"]
    assert [s.table.fqn for s in steps] == gold
    first = steps[0]
    assert first.clone_sql == (
        f"CREATE OR REPLACE TABLE e1_bank_dev.backup.gold__{first.table.name}__20261211 "
        f"DEEP CLONE e1_bank_dev.gold.{first.table.name}"
    )


def test_invalid_catalog_name_is_rejected() -> None:
    with pytest.raises(ValueError, match="invalid identifier"):
        backup.plan_backup("e1_bank_dev; DROP", DAY)


def test_run_backup_logs_every_clone() -> None:
    def respond(sql: str) -> list[tuple[int]]:
        if sql.startswith("DESCRIBE HISTORY"):
            return [(42,)]
        if sql.startswith("SELECT COUNT"):
            return [(1000,)]
        return [(123456,)]

    runner = FakeRunner(respond)
    rows = backup.run_backup(
        runner, "e1_bank_dev", DAY, clock=lambda: datetime(2026, 12, 11, 22, tzinfo=UTC)
    )
    assert len(rows) == len(backup.gold_tables())
    assert all(r.status == "ok" and r.rows == 1000 and r.source_version == 42 for r in rows)
    inserts = [s for s in runner.executed if s.startswith("INSERT INTO e1_bank_dev.gov.backup_log")]
    assert len(inserts) == len(rows)
    assert rows[0].backup_id == 20261211001


def test_failed_clone_is_logged_then_raised() -> None:
    def respond(sql: str) -> list[tuple[int]]:
        if "fact_loan" in sql and sql.startswith("CREATE"):
            raise RuntimeError("storage unavailable")
        return [(1,)]

    runner = FakeRunner(respond)
    with pytest.raises(RuntimeError, match=r"gold\.fact_loan"):
        backup.run_backup(runner, "e1_bank_dev", DAY)
    failed = [s for s in runner.executed if "'failed'" in s]
    assert len(failed) == 1 and "storage unavailable" in failed[0]


def test_expired_clones_keep_the_last_seven_days_and_ignore_other_tables() -> None:
    names = [
        "gold__fact_transaction__20261211",
        "gold__fact_transaction__20261205",
        "gold__fact_transaction__20261204",
        "gold__dim_account__20261101",
        "hand_made_copy",
    ]
    assert backup.expired_clones(names, DAY, keep_days=7) == [
        "gold__dim_account__20261101",
        "gold__fact_transaction__20261204",
    ]


def test_prune_drops_only_expired_clones() -> None:
    listing = [
        ("backup", "gold__fact_loan__20261101", False),
        ("backup", "gold__fact_loan__20261211", False),
    ]
    runner = FakeRunner(lambda sql: listing if sql.startswith("SHOW TABLES") else [(0,)])
    dropped = backup.prune_backups(runner, "e1_bank_dev", DAY)
    assert dropped == ["gold__fact_loan__20261101"]
    assert runner.executed == ["DROP TABLE IF EXISTS e1_bank_dev.backup.gold__fact_loan__20261101"]
