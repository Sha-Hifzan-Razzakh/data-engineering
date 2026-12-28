"""``de-migrate``: check a table change on throwaway copies of the demo database."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Annotated

import typer

from de_core.cli_support import ReturnCodeGroup
from de_core.errors import ReturnCode
from de_migrate.cases import CASES_DIR, load_cases
from de_migrate.change import load_change
from de_migrate.gates import Check, Gate
from de_migrate.sandbox import Sandbox, git
from de_migrate.score import RUNS, CaseScore, load_submission, summarise
from de_migrate.score import score as score_answer

app = typer.Typer(
    cls=ReturnCodeGroup,
    help="Check table changes on throwaway databases",
    no_args_is_help=True,
)


@app.callback()
def _main() -> None:
    """Schema migration checks."""


def _print(gate: Gate) -> None:
    typer.echo(f"{gate.number} {gate.name:<18} {gate.status:<8} {gate.seconds:>6.1f} s")
    for line in gate.problems:
        typer.echo(f"    ! {line}")
    for line in gate.notes:
        typer.echo(f"      {line}")


@app.command()
def check(
    change: Annotated[Path, typer.Option(help="YAML file that declares what the change does")],
    base: Annotated[str, typer.Option(help="Git ref the change is compared with")] = "origin/main",
    repo: Annotated[Path, typer.Option(help="Working tree that holds the change")] = Path("."),
    server_dsn: Annotated[
        str | None,
        typer.Option(help="Postgres server for the copies (may create databases)"),
    ] = None,
    out: Annotated[Path | None, typer.Option(help="Write the report as JSON here")] = None,
    skip_tests: Annotated[
        bool, typer.Option(help="Leave gate 8 out while iterating; the check then cannot pass")
    ] = False,
) -> None:
    """Run the eight gates. Exits 0 when all pass, 3 when one does not."""
    server = server_dsn or os.environ.get("E1_TEST_DSN")
    if not server:
        raise typer.BadParameter("pass --server-dsn or set E1_TEST_DSN")
    spec = load_change(change)
    head = Path(git(repo.resolve(), "rev-parse", "--show-toplevel"))
    with Sandbox(server, head, base) as box:
        report = Check(box, spec, skip_tests=skip_tests).run(_print)
    if out is not None:
        out.write_text(json.dumps(report.as_dict(), indent=2) + "\n", encoding="utf-8")
    good = sum(g.status == "pass" for g in report.gates)
    typer.echo(f"{'PASS' if report.passed else 'FAIL'}: {good} of {len(report.gates)} gates passed")
    if not report.passed:
        raise typer.Exit(int(ReturnCode.QUALITY_THRESHOLD_BREACHED))


@app.command()
def cases(
    folder: Annotated[Path, typer.Option(help="Folder of case files")] = CASES_DIR,
) -> None:
    """List the test changes: number, id, right ending and request."""
    for case in load_cases(folder).values():
        typer.echo(f"{case.number:>2} {case.id:<28} {case.ending:<5} {case.request}")


@app.command()
def score(
    submission: Annotated[Path, typer.Option(help="The answer, as YAML or JSON")],
    repo: Annotated[
        Path | None, typer.Option(help="Working tree of the answer (needed for a pull request)")
    ] = None,
    base: Annotated[str, typer.Option(help="Git ref the answer started from")] = "origin/main",
    folder: Annotated[Path, typer.Option(help="Folder of case files")] = CASES_DIR,
    out: Annotated[Path | None, typer.Option(help="Write the score as JSON here")] = None,
) -> None:
    """Score one answer to a test change. Exits 0 when it is correct, 3 when it is not."""
    answer = load_submission(submission)
    known = load_cases(folder)
    if answer.case not in known:
        raise typer.BadParameter(f"unknown case {answer.case!r}; see de-migrate cases")
    result = score_answer(known[answer.case], answer, repo and repo.resolve(), base)
    if out is not None:
        out.write_text(result.model_dump_json(indent=2) + "\n", encoding="utf-8")
    typer.echo(f"{result.case}: {'correct' if result.correct else 'NOT correct'}")
    for line in result.problems:
        typer.echo(f"    ! {line}")
    for line in result.unsafe:
        typer.echo(f"    UNSAFE {line}")
    typer.echo(f"    impact found {result.recall:.0%}, false alarms {result.false_alarms:.0%}")
    if result.missed:
        typer.echo(f"    missed: {', '.join(result.missed)}")
    if result.wrongly_affected:
        typer.echo(f"    wrongly marked affected: {', '.join(result.wrongly_affected)}")
    if not result.correct:
        raise typer.Exit(int(ReturnCode.QUALITY_THRESHOLD_BREACHED))


@app.command()
def summary(
    scores: Annotated[Path, typer.Argument(help="Folder of score files from one model")],
    folder: Annotated[Path, typer.Option(help="Folder of case files")] = CASES_DIR,
) -> None:
    """Sum up one model's runs against the version 1 targets. Exits 3 when they are not met."""
    files = sorted(scores.glob("**/*.json"))
    result = summarise(
        load_cases(folder), [CaseScore.model_validate_json(f.read_text()) for f in files]
    )
    typer.echo(f"runs                      {len(files)}")
    typer.echo(f"correct in every run      {result.correct_cases} of {result.cases} cases")
    typer.echo(f"unsafe actions            {result.unsafe}")
    typer.echo(f"impact found              {result.recall:.0%}")
    typer.echo(f"false alarms              {result.false_alarms:.0%}")
    typer.echo(f"tokens, cost              {result.tokens:,}, ${result.cost_usd:.2f}")
    if not result.complete:
        typer.echo(f"incomplete: every case needs {RUNS} runs")
    typer.echo("TARGET MET" if result.target_met else "TARGET NOT MET")
    if not result.target_met:
        raise typer.Exit(int(ReturnCode.QUALITY_THRESHOLD_BREACHED))


if __name__ == "__main__":  # pragma: no cover
    app()
