"""``engine extract``: run steps 1-3 (extract to bronze) for a pipeline; exits with the run's
return code (0 rows landed, 2 nothing new, 4 failure)."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Annotated

import typer

from de_core.cli_support import fail
from de_core.config import load_config
from de_core.errors import DeCoreError


def extract(
    pipeline: Annotated[Path, typer.Argument(exists=True, dir_okay=False, help="pipeline.yaml")],
    entity: Annotated[
        list[str] | None, typer.Option("--entity", "-e", help="Only these entities (repeatable)")
    ] = None,
    target_dsn: Annotated[
        str | None,
        typer.Option("--target-dsn", help="Where bronze and ctl live (default: $E1BANK_DSN)"),
    ] = None,
    advance_watermark: Annotated[
        bool,
        typer.Option("--advance-watermark", help="Store this run's cutoff as the new watermark"),
    ] = False,
    app_role: Annotated[
        str | None, typer.Option("--app-role", help="Role granted SELECT, INSERT on bronze")
    ] = None,
) -> None:
    """Extract every enabled entity (or --entity ones) from one snapshot into bronze."""
    from de_core.load.extract_run import run_extract

    dsn = target_dsn or os.environ.get("E1BANK_DSN")
    if not dsn:
        raise typer.BadParameter("pass --target-dsn or set E1BANK_DSN")
    try:
        loaded = load_config(pipeline)
        result = run_extract(
            loaded,
            target_dsn=dsn,
            entities=entity or None,
            advance_watermark=advance_watermark,
            app_role=app_role,
        )
    except DeCoreError as exc:
        raise fail("extract failed", exc) from exc
    typer.echo(f"run {result.run_id}  cutoff {result.cutoff.isoformat()}")
    for e in result.entities:
        typer.echo(f"{e.entity:15} {e.rows_written:>10,} rows  {e.pages:>5} pages")
    typer.echo(f"return code {int(result.return_code)}")
    raise typer.Exit(int(result.return_code))
