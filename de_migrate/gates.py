"""The eight gates, in order, and the report they produce.

======================  =====================================================================
1 static                one Alembic head, no edited revision, no denied SQL, ruff and mypy clean
2 existing database     a copy of the base database takes the migration and P1 then runs with
                        the return codes the unchanged code gives (the demo quarantines rows)
3 new database          a database built from nothing with the changed code also runs like that
4 same schema           2 and 3 end with the same structure
5 data kept             only what the change file declares differs after the migration
6 contracts             generated files are current; policy and compatibility checks pass
7 rollback              the downgrade gives back the base structure and data
8 tests                 the tests for the changed areas pass
======================  =====================================================================

A gate that cannot run because an earlier one failed is ``blocked``, which is not a pass.
"""

from __future__ import annotations

import sys
import time
from collections.abc import Callable, Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Literal

from de_core.errors import DeCoreError
from de_migrate import schema
from de_migrate.change import ChangeSpec
from de_migrate.data import compare_data
from de_migrate.sandbox import Result, Sandbox, git, run
from de_migrate.statements import problems, revision_problems

Status = Literal["pass", "fail", "blocked"]
VERSIONS = "migrations/versions"

CONTRACT_COMMANDS: tuple[tuple[str, ...], ...] = (
    ("e1.catalog.generate", "--check"),
    ("e1.contracts.generate", "--check"),
    ("e1.governance.policy", "--check"),
    ("e1.serving.segments", "--check"),
    ("e1.contracts.policy",),
)

TEST_WORKERS = 4

#: Always run: the code every P1 table change can reach.
CORE_TESTS = (
    "tests/de_core/state",
    "tests/e1/catalog",
    "tests/e1/contracts",
    "tests/e1/governance",
    "tests/e1/p1",
    "tests/e1/serving",
)
#: changed path prefix -> tests added to the core ones
AREA_TESTS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("de_core/", ("tests/de_core",)),
    ("de_assist/", ("tests/assist",)),
    ("e1/replay/", ("tests/e1/replay",)),
    ("e1/p2/", ("tests/e1/p2",)),
    ("sql/e1/p2/", ("tests/e1/p2",)),
    ("e1/p5/", ("tests/e1/p5",)),
    ("sql/e1/p5/", ("tests/e1/p5",)),
    ("e1/recovery/", ("tests/e1/recovery",)),
    ("specs/", ("tests/de_core", "tests/e1/test_spec_paths.py")),
    ("migrations/", ("tests/assist",)),
)


@dataclass
class Gate:
    """One gate's verdict. ``problems`` make it fail; ``notes`` are facts worth reading."""

    number: int
    name: str
    status: Status = "pass"
    problems: list[str] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)
    seconds: float = 0.0


@dataclass
class Report:
    request: str
    base: str
    gates: list[Gate] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return bool(self.gates) and all(g.status == "pass" for g in self.gates)

    def as_dict(self) -> dict[str, Any]:
        return {"passed": self.passed, **asdict(self)}


def changed_files(head: Path, base_sha: str) -> dict[str, str]:
    """path -> A (added), M (modified) or D (deleted), uncommitted and untracked files included."""
    out: dict[str, str] = {}
    for line in git(head, "diff", "--name-status", "--no-renames", base_sha).splitlines():
        status, _, path = line.partition("\t")
        out[path] = status[:1]
    for path in git(head, "ls-files", "--others", "--exclude-standard").splitlines():
        out[path] = "A"
    return out


def tests_for(paths: Sequence[str], head: Path) -> list[str]:
    """The test paths to run for a set of changed files, without paths inside one another."""
    wanted = set(CORE_TESTS)
    for prefix, tests in AREA_TESTS:
        if any(p.startswith(prefix) for p in paths):
            wanted.update(tests)
    wanted.update(p for p in paths if p.startswith("tests/") and Path(p).name.startswith("test_"))
    return sorted(
        t
        for t in wanted
        if (head / t).exists() and not any(t != o and t.startswith(f"{o}/") for o in wanted)
    )


class Check:
    """One run of the gates over ``head`` against ``base_ref``."""

    def __init__(self, box: Sandbox, change: ChangeSpec, *, skip_tests: bool = False) -> None:
        self.box = box
        self.change = change
        self.skip_tests = skip_tests
        self.report = Report(change.request, box.base_sha)
        self.files = changed_files(box.head, box.base_sha)
        self.base_dsn = ""
        self.migrated_dsn = ""
        self.run_dsn = ""
        self.new_dsn = ""
        self.base_codes: dict[str, int] = {}
        self.base_heads: list[str] = []
        self.new_revisions: list[str] = []

    # ------------------------------------------------------------------ running
    def run(self, on_gate: Callable[[Gate], None] = lambda _g: None) -> Report:
        """Run every gate, calling ``on_gate`` as each one finishes."""
        with ThreadPoolExecutor(max_workers=2) as pool:
            # The two database builds take most of the time and share nothing.
            base = pool.submit(self._build, self.box.base, "base")
            new = pool.submit(self._build, self.box.head, "new")
            steps: list[tuple[str, tuple[int, ...], Callable[[Gate], None]]] = [
                ("static", (), self._static),
                ("existing database", (), lambda g: self._existing(g, base)),
                ("new database", (), lambda g: self._new(g, new)),
                ("same schema", (2, 3), self._same_schema),
                ("data kept", (), self._data_kept),
                ("contracts", (), self._contracts),
                ("rollback", (), self._rollback),
                ("tests", (), self._tests),
            ]
            for number, (name, needs, step) in enumerate(steps, start=1):
                gate = Gate(number, name)
                started = time.monotonic()
                failed = [str(n) for n in needs if self.report.gates[n - 1].status != "pass"]
                if failed:
                    self._block(gate, f"gate {' and '.join(failed)} did not pass")
                else:
                    self._guarded(step, gate)
                gate.seconds = round(time.monotonic() - started, 1)
                self.report.gates.append(gate)
                on_gate(gate)
        return self.report

    @staticmethod
    def _guarded(step: Callable[[Gate], None], gate: Gate) -> None:
        try:
            step(gate)
        except DeCoreError as exc:
            gate.problems.append(str(exc))
        except Exception as exc:  # a gate that breaks has not passed
            gate.problems.append(f"the gate itself failed: {type(exc).__name__}: {exc}")
        if gate.problems:
            gate.status = "fail"

    @staticmethod
    def _block(gate: Gate, reason: str) -> None:
        gate.status = "blocked"
        gate.notes.append(reason)

    @staticmethod
    def _require(gate: Gate, what: str, result: Result, *, lines: int = 12) -> bool:
        if result.code == 0:
            return True
        gate.problems.append(f"{what} (exit {result.code})")
        gate.problems += [f"  {ln}" for ln in result.tail(lines)]
        return False

    def _build(self, tree: Path, purpose: str) -> tuple[str, Result]:
        dsn = self.box.create(purpose)
        return dsn, self.box.inside(tree, "build", dsn)[0]

    # ------------------------------------------------------------------ the gates
    def _static(self, gate: Gate) -> None:
        head = self.box.head
        for path, status in sorted(self.files.items()):
            if path.startswith(f"{VERSIONS}/") and path.endswith(".py"):
                if status != "A":
                    gate.problems.append(f"{path}: an existing revision was changed or removed")
                else:
                    gate.problems += revision_problems(head / path)
        before, base_info = self.box.inside(self.box.base, "heads", "-")
        after, head_info = self.box.inside(head, "heads", "-")
        if self._require(gate, "cannot read the base revisions", before):
            self.base_heads = base_info["heads"]
        if self._require(gate, "cannot read the Alembic revisions", after):
            if len(head_info["heads"]) != 1:
                gate.problems.append(f"more than one Alembic head: {', '.join(head_info['heads'])}")
            if base_info:
                known = set(base_info["revisions"])
                self.new_revisions = [r for r in head_info["revisions"] if r not in known]
        gate.notes.append(f"new revisions: {', '.join(self.new_revisions) or 'none'}")
        ruff = [sys.executable, "-m", "ruff"]
        self._require(gate, "ruff check", run([*ruff, "check", "."], head))
        self._require(gate, "ruff format", run([*ruff, "format", "--check", "."], head))
        self._require(gate, "mypy", run([sys.executable, "-m", "mypy"], head))

    def _migrate(self, gate: Gate, dsn: str, direction: str, revision: str) -> bool:
        result, sent = self.box.inside(self.box.head, direction, dsn, revision)
        if not self._require(gate, f"{direction} to {revision}", result):
            return False
        for statement in sent:
            if "alembic_version" not in statement:
                gate.problems += problems(statement)
        return True

    def _existing(self, gate: Gate, build: Future[tuple[str, Result]]) -> None:
        base_dsn, built = build.result()
        if not self._require(gate, "building the base database", built):
            return
        self.base_dsn = base_dsn
        unchanged = self.box.create("unchanged", copy_of=base_dsn)
        result, codes = self.box.inside(self.box.base, "exercise", unchanged)
        if not self._require(gate, "running the unchanged P1", result):
            return
        self.base_codes = codes
        migrated = self.box.create("migrated", copy_of=base_dsn)
        if not self._migrate(gate, migrated, "upgrade", "head"):
            return
        self.migrated_dsn = migrated
        tables = schema.rewritten(schema.storage(base_dsn), schema.storage(migrated))
        gate.notes.append(f"tables rewritten under lock: {', '.join(tables) or 'none'}")
        used = self.box.create("used", copy_of=migrated)
        if self._exercise(gate, used):
            self.run_dsn = used

    def _exercise(self, gate: Gate, dsn: str) -> bool:
        result, codes = self.box.inside(self.box.head, "exercise", dsn)
        if not self._require(gate, "running P1", result):
            return False
        for name, code in codes.items():
            expected = self.base_codes.get(name)
            if code != expected:
                gate.problems.append(f"P1 {name}: return code {code}, unchanged code: {expected}")
        gate.notes.append("P1 " + ", ".join(f"{n}: {c}" for n, c in codes.items()))
        return not gate.problems

    def _new(self, gate: Gate, build: Future[tuple[str, Result]]) -> None:
        dsn, built = build.result()
        if self._require(gate, "building a new database with the changed code", built):
            self.new_dsn = dsn
            self._exercise(gate, dsn)

    def _same_schema(self, gate: Gate) -> None:
        left, right = schema.read_schema(self.run_dsn), schema.read_schema(self.new_dsn)
        gate.problems += schema.compare(left, right, "migrated database", "new database")
        gate.notes.append(f"{len(right)} objects compared")

    def _data_kept(self, gate: Gate) -> None:
        if not self.migrated_dsn:
            self._block(gate, "the migration did not apply")
            return
        found, notes = compare_data(self.base_dsn, self.migrated_dsn, self.change)
        gate.problems += found
        gate.notes += notes

    def _contracts(self, gate: Gate) -> None:
        commands = [*CONTRACT_COMMANDS, ("e1.contracts.compat", "--base", self.box.base_sha)]
        for module, *args in commands:
            result = run([sys.executable, "-m", module, *args], self.box.head)
            self._require(gate, " ".join([module, *args]), result, lines=6)

    def _rollback(self, gate: Gate) -> None:
        if not self.migrated_dsn:
            self._block(gate, "the migration did not apply")
            return
        if not self.new_revisions:
            gate.notes.append("no new revision, so nothing to downgrade")
            return
        rolled = self.box.create("rolledback", copy_of=self.migrated_dsn)
        if not self._migrate(gate, rolled, "downgrade", self.base_heads[0]):
            return
        gate.problems += schema.compare(
            schema.read_schema(self.base_dsn), schema.read_schema(rolled), "base", "downgrade"
        )
        lost: dict[str, set[str]] = {}
        if not self.change.rollback_restores_data:
            tables = self.change.drops.keys() | self.change.value_changes.keys()
            lost = {t: self.change.lossy_columns(t) for t in tables}
            for table, cols in sorted(lost.items()):
                gate.notes.append(f"{table}: data not restored for {', '.join(sorted(cols))}")
        same = ChangeSpec(request="downgrade")
        gate.problems += compare_data(self.base_dsn, rolled, same, unchecked=lost)[0]

    def _pytest(self, path: str) -> Result:
        return run(
            [sys.executable, "-m", "pytest", "-q", "--tb=short", path],
            self.box.head,
            env={"E1_TEST_DSN": self.box.server_dsn, "PYTEST_ADDOPTS": "--show-capture=no"},
            timeout=2400,
        )

    def _tests(self, gate: Gate) -> None:
        if self.skip_tests:
            self._block(gate, "skipped by --skip-tests")
            return
        head = self.box.head
        paths = tests_for(list(self.files), head)
        # One process per area: tests that set up logging would otherwise reach the next area
        # (tests/de_core/state breaks an engine test that way), and areas can run side by side.
        with ThreadPoolExecutor(max_workers=TEST_WORKERS) as pool:
            results = list(pool.map(self._pytest, paths))
        for path, result in zip(paths, results, strict=True):
            if self._require(gate, f"pytest {path}", result, lines=20):
                gate.notes.append(f"{path}: {result.tail(1)[0]}")
        if any(p.startswith("inspector/src/") for p in self.files):
            app = head / "inspector"
            if not (app / "node_modules").is_dir():
                self._require(gate, "npm ci", run(["npm", "ci"], app))
            self._require(gate, "inspector typecheck", run(["npm", "run", "typecheck"], app))
