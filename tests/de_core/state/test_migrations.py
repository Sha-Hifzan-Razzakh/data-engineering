import psycopg
import pytest
from typer.testing import CliRunner

from de_core.state import migrate
from de_core.state.cli import app

pytestmark = pytest.mark.db

SCHEMAS = {"src", "bronze", "silver", "gold", "quarantine", "ctl", "stage"}
CTL_TABLES = {
    "pipeline",
    "pipeline_entity",
    "column_map",
    "quality_rule",
    "watermark",
    "run",
    "step_log",
    "reconciliation",
    "observation",
}


def _schemas(dsn: str) -> set[str]:
    with psycopg.connect(dsn) as conn:
        rows = conn.execute("SELECT schema_name FROM information_schema.schemata").fetchall()
    return {r[0] for r in rows}


def _ctl_tables(dsn: str) -> set[str]:
    with psycopg.connect(dsn) as conn:
        rows = conn.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = 'ctl'"
        ).fetchall()
    return {r[0] for r in rows}


def test_upgrade_downgrade_upgrade_on_empty_database(pg_dsn: str) -> None:
    migrate.upgrade(pg_dsn)
    migrate.downgrade(pg_dsn)
    assert not SCHEMAS & _schemas(pg_dsn)
    migrate.upgrade(pg_dsn)
    assert _schemas(pg_dsn) >= SCHEMAS


def test_all_schemas_and_control_tables_exist(pg_dsn: str) -> None:
    migrate.upgrade(pg_dsn)
    assert _schemas(pg_dsn) >= SCHEMAS
    assert _ctl_tables(pg_dsn) >= CTL_TABLES  # later revisions add more ctl tables


def test_return_code_check_rejects_5(pg_dsn: str) -> None:
    migrate.upgrade(pg_dsn)
    with psycopg.connect(pg_dsn) as conn:
        conn.execute(
            "INSERT INTO ctl.pipeline (pipeline_id, version, owner, config_hash)"
            " VALUES ('p', 1, 'me', repeat('a', 64))"
        )
        run_id = conn.execute(
            "INSERT INTO ctl.run (pipeline_id, config_hash) VALUES ('p', repeat('a', 64))"
            " RETURNING run_id"
        ).fetchone()
        assert run_id is not None
        with pytest.raises(psycopg.errors.CheckViolation):
            conn.execute("UPDATE ctl.run SET return_code = 5 WHERE run_id = %s", run_id)


def test_watermark_load_type_requires_column(pg_dsn: str) -> None:
    migrate.upgrade(pg_dsn)
    with psycopg.connect(pg_dsn) as conn:
        conn.execute(
            "INSERT INTO ctl.pipeline (pipeline_id, version, owner, config_hash)"
            " VALUES ('p', 1, 'me', repeat('a', 64))"
        )
        with pytest.raises(psycopg.errors.CheckViolation):
            conn.execute(
                "INSERT INTO ctl.pipeline_entity"
                " (pipeline_id, entity, source_table, bronze, load_type, primary_key)"
                " VALUES ('p', 'transaction', 'transaction', 'bronze.x', 'watermark', '{id}')"
            )


def test_cli_upgrade_and_downgrade(pg_dsn: str) -> None:
    runner = CliRunner()
    assert runner.invoke(app, ["upgrade", "--dsn", pg_dsn]).exit_code == 0
    assert "ctl" in _schemas(pg_dsn)
    assert runner.invoke(app, ["downgrade", "--dsn", pg_dsn]).exit_code == 0
    assert "ctl" not in _schemas(pg_dsn)


def test_to_sqlalchemy_url() -> None:
    assert migrate.to_sqlalchemy_url("postgresql://u@h:1/d") == "postgresql+psycopg://u@h:1/d"
    with pytest.raises(ValueError):
        migrate.to_sqlalchemy_url("mysql://x")
