from e1.recovery import gov_tables
from e1.recovery.backup import BackupLogRow
from e1.recovery.restore import DrillResult
from e1.recovery.retention import RetentionResult


def test_recovery_sql_is_up_to_date() -> None:
    assert gov_tables.main(["--check"]) == 0


def test_log_rows_match_their_tables() -> None:
    for row_type, table in [
        (BackupLogRow, gov_tables.BACKUP_LOG),
        (DrillResult, gov_tables.RESTORE_DRILL),
        (RetentionResult, gov_tables.RETENTION_RUN),
    ]:
        assert tuple(row_type.__dataclass_fields__) == table.column_names


def test_statements_fill_in_the_catalog() -> None:
    stmts = gov_tables.statements(gov_tables.render_ddl(), "e1_bank_dev")
    assert stmts[0] == "CREATE SCHEMA IF NOT EXISTS e1_bank_dev.gov"
    assert all("__CATALOG__" not in s for s in stmts)
    assert sum(s.startswith("CREATE TABLE") for s in stmts) == len(gov_tables.GOV_TABLES)
