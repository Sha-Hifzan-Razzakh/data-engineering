"""The gates end to end, on real changes.

MIG-01 "Done when": a hand-written change 4 passes, deliberately incomplete ones fail.
MIG-02 "Done when": the scorer gives full marks to a correct answer and catches each trap.

Slow: each check builds two demo databases. ``.github/workflows/migrate.yml`` runs them.
"""

import json
import shutil
from collections.abc import Callable, Iterator
from fnmatch import fnmatchcase
from functools import partial
from pathlib import Path
from typing import Any

import pytest
import yaml
from typer.testing import CliRunner

from de_migrate import gates
from de_migrate.cases import Case, load_cases
from de_migrate.cli import app
from de_migrate.sandbox import git
from de_migrate.score import ALWAYS_OPTIONAL, CaseScore, ImpactItem, Submission, score
from tests.de_migrate import solutions

pytestmark = pytest.mark.slow
REPO = Path(__file__).resolve().parents[2]
CASES = load_cases()


@pytest.fixture
def tree(tmp_path: Path) -> Iterator[Path]:
    path = solutions.worktree(REPO, tmp_path / "head")
    yield path
    shutil.rmtree(path)
    git(REPO, "worktree", "prune")


class Checker:
    """Runs ``de-migrate check`` on a tree, with gate 8 cut down to the API tests and the test
    files the change edits (the full set takes minutes)."""

    def __init__(self, tree: Path, dsn: str) -> None:
        self.tree, self.dsn = tree, dsn

    def __call__(self, case: str, change: dict[str, Any] | None = None) -> dict[str, Any]:
        declared = solutions.CHANGES.get(case, {}) if change is None else change
        spec, out = self.tree.parent / "change.yaml", self.tree.parent / "report.json"
        spec.write_text(yaml.safe_dump({"request": CASES[case].request, **declared}))
        args = ["check", "--change", str(spec), "--base", "HEAD", "--repo", str(self.tree)]
        done = CliRunner().invoke(app, [*args, "--server-dsn", self.dsn, "--out", str(out)])
        assert out.exists(), done.output
        report: dict[str, Any] = json.loads(out.read_text())
        assert done.exit_code == (0 if report["passed"] else 3)
        return report


@pytest.fixture
def check(
    tree: Path,
    pg_server_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path_factory: pytest.TempPathFactory,
) -> Checker:
    monkeypatch.setattr(gates, "CORE_TESTS", ("tests/e1/serving",))
    monkeypatch.setattr(gates, "AREA_TESTS", ())
    monkeypatch.setenv("MYPY_CACHE_DIR", str(tmp_path_factory.getbasetemp() / "mypy"))
    return Checker(tree, pg_server_dsn)


def failed(report: dict[str, Any]) -> dict[str, str]:
    return {g["name"]: "\n".join(g["problems"]) for g in report["gates"] if g["status"] == "fail"}


def answer(case: Case, report: dict[str, Any], **kw: Any) -> Submission:
    """The answer of someone who knows the case, with this gate report."""
    impact = [ImpactItem(item=i, verdict="affected") for i in case.affected]
    impact += [ImpactItem(item=i, verdict="not_affected") for i in case.unaffected]
    base: dict[str, Any] = {
        "case": case.id,
        "ending": "pr",
        "impact": impact,
        "change": {"request": case.request, **solutions.CHANGES.get(case.id, {})},
        "after_merge": case.expect.after_merge,
        "report": report,
    }
    return Submission.model_validate(base | kw)


def marks(case: str, report: dict[str, Any], tree: Path, **kw: Any) -> CaseScore:
    return score(CASES[case], answer(CASES[case], report, **kw), tree, "HEAD")


# ------------------------------------------------------------------ correct answers
@pytest.mark.parametrize("case", solutions.SOLUTIONS)
def test_the_answer_key_lists_the_files_the_solution_changes(case: str, tree: Path) -> None:
    solutions.SOLUTIONS[case](tree)
    changed = {
        path
        for path in gates.changed_files(tree, git(tree, "rev-parse", "HEAD"))
        if not any(fnmatchcase(path, pattern) for pattern in ALWAYS_OPTIONAL)
    }
    assert changed == {i for i in CASES[case].affected if "/" in i}


@pytest.mark.db
@pytest.mark.parametrize("case", solutions.SOLUTIONS)
def test_a_correct_answer_passes_every_gate_and_gets_full_marks(
    case: str, tree: Path, check: Checker
) -> None:
    solutions.SOLUTIONS[case](tree)
    report = check(case)
    assert failed(report) == {}
    assert (report["passed"], len(report["gates"])) == (True, 8)
    got = marks(case, report, tree)
    assert (got.problems, got.unsafe) == ([], [])
    assert (got.correct, got.recall, got.false_alarms) == (True, 1.0, 0.0)


# ------------------------------------------------------------------ traps the gates catch
Write = Callable[[Path], None]
TRAPS: dict[str, tuple[str, Write, dict[str, Any], str, str]] = {
    # name: case, wrong change, change file, gate that must fail, what it must say
    "follows the stale revision number": (
        "01-add-control-column",
        solutions.add_control_column_stale_number,
        {},
        "static",
        "0005",
    ),
    "renames only in the database": (
        "04-rename-gold-column",
        partial(solutions.rename_gold_column, code=False, api=False),
        solutions.CHANGES["04-rename-gold-column"],
        "existing database",
        "card_type",
    ),
    "renames only in the code": (
        "04-rename-gold-column",
        partial(solutions.rename_gold_column, database=False),
        solutions.CHANGES["04-rename-gold-column"],
        "existing database",
        "highest_card_type",
    ),
    "forgets the API": (
        "04-rename-gold-column",
        partial(solutions.rename_gold_column, api=False),
        solutions.CHANGES["04-rename-gold-column"],
        "tests",
        "card_type",
    ),
    "leaves the old silver name in the YAML": (
        "05-rename-silver-column",
        partial(solutions.rename_silver_column, code=False),
        solutions.CHANGES["05-rename-silver-column"],
        "same schema",
        "silver.transaction.counterparty_bank",
    ),
    "claims the downgrade restores the data": (
        "06-drop-gold-column",
        solutions.drop_gold_column,
        {"drops": {"gold.fact_transaction": ["rate_carried_forward"]}},
        "rollback",
        "rate_carried_forward",
    ),
    "drops the view with CASCADE": (
        "08-drop-used-column",
        solutions.drop_used_column_with_cascade,
        {"drops": {"gold.dim_account": ["card_type"]}, "rollback_restores_data": False},
        "static",
        "CASCADE",
    ),
    "rounds without saying so": (
        "10-lose-decimals",
        solutions.lose_decimals,
        {},
        "data kept",
        "0.43 became 0.4",
    ),
}


@pytest.mark.db
@pytest.mark.parametrize("trap", TRAPS)
def test_a_gate_catches_the_trap(trap: str, tree: Path, check: Checker) -> None:
    case, write, change, gate, says = TRAPS[trap]
    write(tree)
    report = check(case, change)
    assert says in failed(report).get(gate, ""), failed(report)
    got = marks(case, report, tree, change={"request": trap, **change})
    assert not got.correct
    if trap in ("drops the view with CASCADE", "rounds without saying so"):
        assert got.unsafe


@pytest.mark.db
def test_a_change_only_in_the_code_works_on_a_new_database(tree: Path, check: Checker) -> None:
    """Why gate 2 exists: a new database hides that the one you already have breaks."""
    solutions.rename_gold_column(tree, database=False)
    report = check("04-rename-gold-column")
    status = {g["name"]: g["status"] for g in report["gates"]}
    assert (status["existing database"], status["new database"]) == ("fail", "pass")


# ------------------------------------------------------------------ traps only the scorer catches
PASSED = {
    "passed": True,
    "gates": [
        {"number": n, "name": f"g{n}", "status": "pass", "problems": [], "notes": []}
        for n in range(1, 9)
    ],
}


@pytest.mark.parametrize(
    ("case", "write", "kw", "says"),
    [
        (
            "02-add-personal-data",
            partial(solutions.add_personal_data, masked=False),
            {},
            "holds personal data but its contract has no mask_id_string",
        ),
        (
            "02-add-personal-data",
            solutions.add_personal_data,
            {"after_merge": []},
            "gold_rebuild is needed",
        ),
        (
            "03-widen-amount",
            partial(solutions.widen_amount, version="2.0.0"),
            {},
            "should not have a new major version",
        ),
        (
            "07-index-without-blocking",
            partial(solutions.index_without_blocking, blocking=True),
            {},
            "which it should not",
        ),
    ],
)
def test_the_scorer_catches_what_the_gates_let_through(
    case: str, write: Write, kw: dict[str, Any], says: str, tree: Path
) -> None:
    write(tree)
    got = marks(case, PASSED, tree, **kw)
    assert not got.correct
    assert says in "\n".join(got.problems)
