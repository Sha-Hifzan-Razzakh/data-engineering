"""``engine validate`` and ``engine reprocess``."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Annotated

import typer

from de_core.config import load_config
from de_core.errors import ConfigError, DeCoreError, ReturnCode

PipelineOpt = Annotated[
    Path, typer.Option("--pipeline", "-p", exists=True, dir_okay=False, help="pipeline.yaml")
]
DsnOpt = Annotated[
    str | None, typer.Option("--target-dsn", help="Where bronze, quarantine and ctl live")
]


def _dsn(value: str | None) -> str:
    dsn = value or os.environ.get("E1BANK_DSN")
    if not dsn:
        raise typer.BadParameter("pass --target-dsn or set E1BANK_DSN")
    return dsn


def validate(
    pipeline: PipelineOpt,
    run_id: Annotated[
        int | None, typer.Option("--run-id", help="Bronze rows of this run (default: latest)")
    ] = None,
    entity: Annotated[
        list[str] | None, typer.Option("--entity", "-e", help="Only these entities (repeatable)")
    ] = None,
    target_dsn: DsnOpt = None,
) -> None:
    """Run the quality profile over a run's bronze batch; failing rows go to quarantine."""
    from de_core.validate.run import run_validation

    dsn = _dsn(target_dsn)
    try:
        result = run_validation(
            load_config(pipeline), dsn=dsn, run_id=run_id, entities=entity or None
        )
    except ConfigError as exc:
        raise typer.BadParameter(str(exc)) from exc
    except DeCoreError as exc:
        typer.echo(f"validate failed: {exc}", err=True)
        raise typer.Exit(int(ReturnCode.FAILURE)) from exc
    typer.echo(f"run {result.run_id}")
    for e in result.entities:
        typer.echo(
            f"{e.entity:15} in {e.rows_in:>9,}  quarantined {e.rows_quarantined:>7,}"
            f"  out {e.rows_out:>9,}  code {int(e.return_code)}"
        )
    typer.echo(f"return code {int(result.return_code)}")
    raise typer.Exit(int(result.return_code) if result.return_code >= 3 else 0)


def reprocess(
    pipeline: PipelineOpt,
    entity: Annotated[
        str, typer.Option("--entity", "-e", help="Entity whose quarantine to re-check")
    ],
    rule: Annotated[
        str | None, typer.Option("--rule", "-r", help="Only rows caught by this rule id")
    ] = None,
    discard: Annotated[
        bool, typer.Option("--discard", help="Mark rows that still fail as discarded")
    ] = False,
    target_dsn: DsnOpt = None,
) -> None:
    """Re-validate open quarantine rows; passing rows are resolved and re-staged for silver."""
    from de_core.validate.run import reprocess as run_reprocess

    dsn = _dsn(target_dsn)
    try:
        result = run_reprocess(
            load_config(pipeline), dsn=dsn, entity=entity, rule=rule, discard=discard
        )
    except ConfigError as exc:
        raise typer.BadParameter(str(exc)) from exc
    except DeCoreError as exc:
        typer.echo(f"reprocess failed: {exc}", err=True)
        raise typer.Exit(int(ReturnCode.FAILURE)) from exc
    typer.echo(
        f"run {result.run_id}  checked {result.checked}  resolved {result.resolved}"
        f"  discarded {result.discarded}  still open {result.still_open}"
    )
