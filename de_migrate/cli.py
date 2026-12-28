"""``de-migrate``: check a table change on throwaway copies of the demo database."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Annotated

import typer

from de_core.cli_support import ReturnCodeGroup
from de_core.errors import ReturnCode
from de_migrate.change import load_change
from de_migrate.gates import Check, Gate
from de_migrate.sandbox import Sandbox, git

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


if __name__ == "__main__":  # pragma: no cover
    app()
