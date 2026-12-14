"""Extract run: every entity from one snapshot into bronze, with run audit and reconciliation."""

from __future__ import annotations

import os
from collections.abc import Iterator
from pathlib import Path

import psycopg
import pytest
from typer.testing import CliRunner

from de_core.cli import app
from de_core.config import LoadedConfig, load_config, parse_config
from de_core.errors import ConfigError, ReturnCode
from de_core.load import run_extract
from de_core.state import migrate
from e1.replay import engine

REPO = Path(__file__).resolve().parents[3]
P1_PIPELINE = REPO / "specs" / "E1-uae-bank" / "P1-core-banking-batch" / "pipeline.yaml"
FIXTURES = REPO / "tests" / "e1" / "replay" / "fixtures"
SRC_TO_BRONZE = {
    "transaction": "berka__trans",
    "account": "berka__account",
    "client": "berka__client",
    "disposition": "berka__disp",
    "loan": "berka__loan",
    "card": "berka__card",
    "standing_order": "berka__order",
    "district": "berka__district",
}

pytestmark = pytest.mark.db


def _loaded(dsn: str, *, overlap: str | None = None) -> LoadedConfig:
    if overlap is None:
        return load_config(P1_PIPELINE, env={"E1BANK_DSN": dsn})
    text = P1_PIPELINE.read_text().replace("overlap: 5m", f"overlap: {overlap}")
    return parse_config(text, env={"E1BANK_DSN": dsn})


def _count(dsn: str, query: str) -> int:
    with psycopg.connect(dsn) as conn:
        row = conn.execute(query).fetchone()
    assert row is not None
    return int(row[0])


def _bronze_name(entity: str, loaded: LoadedConfig) -> str:
    return loaded.config.entity(entity).entity.bronze


@pytest.fixture
def bank(pg_dsn: str) -> Iterator[str]:
    migrate.upgrade(pg_dsn)
    engine.init(pg_dsn, FIXTURES)
    engine.advance(pg_dsn, 120)  # the whole fixture bank
    yield pg_dsn


def test_every_entity_lands_in_bronze_with_audit(bank: str) -> None:
    loaded = _loaded(bank)
    result = run_extract(loaded, target_dsn=bank)
    assert result.return_code is ReturnCode.SUCCESS
    for ent in result.entities:
        table = loaded.config.entity(ent.entity).entity.source_table
        src = _count(bank, f"SELECT count(*) FROM src.{table}")
        assert ent.rows_read == ent.rows_written == src > 0, ent.entity
        assert _count(bank, f"SELECT count(*) FROM {ent.bronze_table}") == src
    with psycopg.connect(bank) as conn:
        run = conn.execute(
            "SELECT status, return_code, rows_read, rows_written FROM ctl.run WHERE run_id = %s",
            (result.run_id,),
        ).fetchone()
        recon = conn.execute(
            "SELECT count(*), bool_and(matches_source) FROM ctl.reconciliation WHERE run_id = %s",
            (result.run_id,),
        ).fetchone()
        steps = conn.execute(
            "SELECT count(*) FROM ctl.step_log WHERE run_id = %s", (result.run_id,)
        ).fetchone()
        audit = conn.execute(
            "SELECT bool_and(_run_id = %s AND _row_hash IS NOT NULL AND _src_updated_at IS NOT NULL"
            " AND _source_ref LIKE 'src.transaction[%%') FROM bronze.berka__trans",
            (result.run_id,),
        ).fetchone()
    assert run == ("succeeded", 0, result.rows_written, result.rows_written)
    assert recon == (16, True)
    assert steps == (8,)
    assert audit == (True,)


def test_watermark_moves_only_when_asked_and_next_run_reads_only_changes(bank: str) -> None:
    loaded = _loaded(bank, overlap="0s")
    first = run_extract(loaded, target_dsn=bank, entities=["transaction", "account"])
    assert _count(bank, "SELECT count(*) FROM ctl.watermark") == 0
    second = run_extract(
        loaded, target_dsn=bank, entities=["transaction", "account"], advance_watermark=True
    )
    assert second.entities[0].rows_written == first.entities[0].rows_written
    assert _count(bank, "SELECT count(*) FROM ctl.watermark") == 2
    # nothing changed since the cutoff: no new data
    third = run_extract(loaded, target_dsn=bank, entities=["transaction", "account"],
                        advance_watermark=True)  # fmt: skip
    assert third.return_code is ReturnCode.NO_NEW_DATA
    assert third.rows_written == 0
    # one account changes in the source: only it is read next time
    with psycopg.connect(bank) as conn:
        conn.execute("UPDATE src.account SET current_balance = 1 WHERE account_id = 1")
    fourth = run_extract(loaded, target_dsn=bank, entities=["account"], advance_watermark=True)
    assert [(e.entity, e.rows_written) for e in fourth.entities] == [("account", 1)]


def test_a_failure_lands_nothing_and_marks_the_run_failed(bank: str) -> None:
    with psycopg.connect(bank, autocommit=True) as conn:
        conn.execute("ALTER TABLE src.card RENAME COLUMN issued_date TO issued_on")
    loaded = _loaded(bank)
    with pytest.raises(Exception, match="issued_date"):
        run_extract(loaded, target_dsn=bank)
    with psycopg.connect(bank) as conn:
        status = conn.execute("SELECT status, return_code FROM ctl.run").fetchone()
        landed = conn.execute(
            "SELECT count(*) FROM information_schema.tables WHERE table_schema = 'bronze'"
        ).fetchone()
    assert status == ("failed", 4)
    assert landed == (0,)  # earlier entities rolled back with the failing one


def test_unknown_entity_is_rejected(bank: str) -> None:
    with pytest.raises(ConfigError, match="nope"):
        run_extract(_loaded(bank), target_dsn=bank, entities=["nope"])


def test_cli_extract_and_replay(bank: str) -> None:
    runner = CliRunner()
    result = runner.invoke(
        app, ["extract", str(P1_PIPELINE), "-e", "district"], env={"E1BANK_DSN": bank}
    )
    assert result.exit_code == 0, result.output
    assert "district" in result.stdout and "return code 0" in result.stdout
    help_ = runner.invoke(app, ["replay", "--help"])
    assert help_.exit_code == 0 and "advance" in help_.stdout


def test_cli_extract_exits_with_the_return_code(bank: str) -> None:
    """E4: ``engine extract`` exits with the code it prints; a run with no new rows is 2 and
    ``skipped`` (D6)."""
    runner = CliRunner()
    with psycopg.connect(bank, autocommit=True) as conn:
        conn.execute("DELETE FROM src.card")  # nothing to read for this entity
    args = ["extract", str(P1_PIPELINE), "-e", "card"]
    again = runner.invoke(app, args, env={"E1BANK_DSN": bank})
    assert "return code 2" in again.stdout, again.output
    assert again.exit_code == 2, again.output
    with psycopg.connect(bank) as conn:
        row = conn.execute(
            "SELECT status, return_code FROM ctl.run ORDER BY run_id DESC LIMIT 1"
        ).fetchone()
    assert row == ("skipped", 2)
    missing = runner.invoke(app, args, env={"E1BANK_DSN": ""})
    assert missing.exit_code == 64, missing.output  # E1: usage error, not 2


@pytest.mark.slow
def test_full_berka_extract_matches_src(pg_dsn: str) -> None:
    data_dir = os.environ.get("BERKA_DATA_DIR")
    if not data_dir:
        pytest.skip("set BERKA_DATA_DIR to the Berka .asc files")
    migrate.upgrade(pg_dsn)
    engine.init(pg_dsn, Path(data_dir))
    engine.advance(pg_dsn, 3000)
    loaded = _loaded(pg_dsn)
    result = run_extract(loaded, target_dsn=pg_dsn)
    by_entity = {e.entity: e for e in result.entities}
    assert by_entity["transaction"].rows_written == 1_056_320
    for name, bronze in SRC_TO_BRONZE.items():
        table = loaded.config.entity(name).entity.source_table
        assert _count(pg_dsn, f"SELECT count(*) FROM bronze.{bronze}") == _count(
            pg_dsn, f"SELECT count(*) FROM src.{table}"
        ), name
