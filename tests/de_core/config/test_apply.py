from __future__ import annotations

import psycopg
import pytest
import yaml
from typer.testing import CliRunner

from de_core.cli import app
from de_core.config import apply, parse_config
from de_core.state.migrate import upgrade
from tests.de_core.p1 import P1_PIPELINE, load_p1

pytestmark = pytest.mark.db


def _snapshot(conn: psycopg.Connection) -> dict[str, list[tuple[object, ...]]]:
    return {
        "pipeline": conn.execute(
            "SELECT pipeline_id, version, owner, config_hash, enabled FROM ctl.pipeline"
        ).fetchall(),
        "entity": conn.execute("SELECT * FROM ctl.pipeline_entity ORDER BY entity").fetchall(),
        "column_map": conn.execute(
            "SELECT * FROM ctl.column_map ORDER BY entity, ordinal"
        ).fetchall(),
        "quality_rule": conn.execute("SELECT * FROM ctl.quality_rule ORDER BY rule_id").fetchall(),
    }


def test_config_apply_is_idempotent(pg_dsn: str) -> None:
    upgrade(pg_dsn)
    loaded = load_p1()
    with psycopg.connect(pg_dsn) as conn:
        first = apply(conn, loaded)
        before = _snapshot(conn)
        second = apply(conn, loaded)
        after = _snapshot(conn)
    assert first == second
    assert before == after
    assert first.entities == 8
    assert first.columns == len(after["column_map"]) == 64
    assert first.rules == len(after["quality_rule"]) > 0


def test_config_apply_writes_metadata(pg_dsn: str) -> None:
    upgrade(pg_dsn)
    with psycopg.connect(pg_dsn) as conn:
        apply(conn, load_p1())
        row = conn.execute(
            "SELECT load_type, primary_key, watermark_column, overlap::text, quarantine_table"
            " FROM ctl.pipeline_entity WHERE entity = 'transaction'"
        ).fetchone()
        assert row == (
            "watermark",
            ["trans_id"],
            "updated_at",
            "00:05:00",
            "quarantine.transaction",
        )
        col = conn.execute(
            'SELECT source_columns, target_type, transform, is_pii, "references", on_missing'
            " FROM ctl.column_map WHERE entity = 'transaction' AND target_column = 'account_id'"
        ).fetchone()
        assert col == (
            ["account_id"],
            "bigint",
            None,
            False,
            "silver.account.account_id",
            "inferred_member",
        )
        rule = conn.execute(
            "SELECT kind, expression, action FROM ctl.quality_rule"
            " WHERE rule_id = 'e1_p1_core_banking.transaction.amount_czk.non_negative'"
        ).fetchone()
        assert rule == ("range", '"amount_czk" >= 0', "quarantine")
        district = conn.execute(
            "SELECT load_type, watermark_column FROM ctl.pipeline_entity WHERE entity = 'district'"
        ).fetchone()
        assert district == ("full", None)


def test_removed_entity_is_disabled_not_deleted(pg_dsn: str) -> None:
    upgrade(pg_dsn)
    raw = yaml.safe_load(P1_PIPELINE.read_text())
    with psycopg.connect(pg_dsn) as conn:
        apply(conn, load_p1())
        raw["entities"] = [e for e in raw["entities"] if e["name"] != "card"]
        apply(conn, parse_config(yaml.safe_dump(raw), env={"E1BANK_DSN": "postgresql://u@h/d"}))
        rows = dict(conn.execute("SELECT entity, enabled FROM ctl.pipeline_entity").fetchall())
    assert rows["card"] is False
    assert rows["transaction"] is True


def test_cli_config_apply_and_validate(pg_dsn: str) -> None:
    runner = CliRunner()
    result = runner.invoke(app, ["db", "upgrade", "--dsn", pg_dsn])
    assert result.exit_code == 0, result.output
    result = runner.invoke(app, ["config", "validate", str(P1_PIPELINE)])
    assert result.exit_code == 0, result.output
    assert "e1_p1_core_banking: 8 entities" in result.stdout
    result = runner.invoke(app, ["config", "apply", str(P1_PIPELINE), "--dsn", pg_dsn])
    assert result.exit_code == 0, result.output
    assert "applied e1_p1_core_banking: 8 entities, 64 columns" in result.stdout
