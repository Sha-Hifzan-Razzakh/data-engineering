from pathlib import Path

import pytest
from typer.testing import CliRunner

from e1.replay.cli import app

pytestmark = pytest.mark.db


def test_cli_init_advance_status(bank_dsn: str, fixtures_dir: Path) -> None:
    runner = CliRunner()
    result = runner.invoke(app, ["init", "--data-dir", str(fixtures_dir), "--dsn", bank_dsn])
    assert result.exit_code == 0, result.output
    assert "transaction" in result.output
    result = runner.invoke(app, ["advance", "--days", "3", "--dsn", bank_dsn])
    assert result.exit_code == 0, result.output
    assert "2021-01-01 to 2021-01-03" in result.output
    result = runner.invoke(app, ["status", "--dsn", bank_dsn])
    assert result.exit_code == 0, result.output
    assert "replay date      2021-01-03" in result.output


def test_cli_needs_a_dsn(fixtures_dir: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("E1BANK_DSN", raising=False)
    result = CliRunner().invoke(app, ["status"])
    assert result.exit_code != 0
