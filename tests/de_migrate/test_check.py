"""MIG-01 "Done when": a hand-written change 4 passes, deliberately incomplete ones fail.

Slow: each check builds two demo databases. ``.github/workflows/migrate.yml`` runs them.
"""

import json
import shutil
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

from de_migrate import gates
from de_migrate.cli import app
from tests.de_migrate import rename_card_type

pytestmark = [pytest.mark.db, pytest.mark.slow]
REPO = Path(__file__).resolve().parents[2]


@pytest.fixture
def tree(tmp_path: Path) -> Iterator[Path]:
    path = rename_card_type.worktree(REPO, tmp_path / "head")
    yield path
    shutil.rmtree(path)
    gates.git(REPO, "worktree", "prune")


def check(
    tree: Path, dsn: str, monkeypatch: pytest.MonkeyPatch
) -> tuple[int, dict[str, dict[str, Any]]]:
    """Run the command with gate 8 limited to the API tests (the full set takes minutes)."""
    monkeypatch.setattr(gates, "CORE_TESTS", ("tests/e1/serving",))
    monkeypatch.setattr(gates, "AREA_TESTS", ())
    change, out = tree.parent / "change.yaml", tree.parent / "report.json"
    change.write_text(rename_card_type.CHANGE)
    args = ["check", "--change", str(change), "--base", "HEAD", "--repo", str(tree)]
    done = CliRunner().invoke(app, [*args, "--server-dsn", dsn, "--out", str(out)])
    assert out.exists(), done.output
    report = json.loads(out.read_text())
    return done.exit_code, {g["name"]: g for g in report["gates"]}


def failed(result: dict[str, dict[str, Any]]) -> set[str]:
    return {name for name, g in result.items() if g["status"] == "fail"}


def test_the_complete_rename_passes_all_eight_gates(
    tree: Path, pg_server_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    rename_card_type.apply(tree)
    code, result = check(tree, pg_server_dsn, monkeypatch)
    assert {n: g["problems"] for n, g in result.items() if g["status"] != "pass"} == {}
    assert (code, len(result)) == (0, 8)


def test_a_rename_that_forgets_the_api_fails_on_the_api_tests(
    tree: Path, pg_server_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    rename_card_type.apply(tree, api=False)
    code, result = check(tree, pg_server_dsn, monkeypatch)
    assert code == 3
    assert failed(result) == {"tests"}


def test_a_rename_only_in_the_database_fails_when_the_pipeline_runs(
    tree: Path, pg_server_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    rename_card_type.apply(tree, api=False, pipeline=False)
    code, result = check(tree, pg_server_dsn, monkeypatch)
    assert code == 3
    assert "existing database" in failed(result)
    assert "card_type" in "\n".join(result["existing database"]["problems"])
    assert result["same schema"]["status"] == "blocked"


def test_a_rename_only_in_the_code_leaves_existing_databases_behind(
    tree: Path, pg_server_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The gap the repo has today: new databases work, the one you already have breaks."""
    rename_card_type.apply(tree)
    next(tree.glob("migrations/versions/*_highest_card_type.py")).unlink()
    code, result = check(tree, pg_server_dsn, monkeypatch)
    assert code == 3
    assert {"existing database", "data kept"} <= failed(result)
    assert result["new database"]["status"] == "pass"
