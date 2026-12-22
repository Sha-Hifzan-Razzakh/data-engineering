"""``engine tables ...`` and ``engine pipeline ...`` commands for API and file pipelines.

``pipeline entity`` and ``pipeline gold`` exit with the run's return code. An error that isn't a
return code (config, database) prints one line and exits 4 (:mod:`de_core.cli_support`).
"""

from __future__ import annotations

import os
from datetime import date, datetime
from pathlib import Path
from typing import Literal

import typer

from de_core.cli_support import fail
from de_core.config.loader import load_config
from de_core.db import connect
from de_core.errors import DeCoreError
from de_core.pipeline.api_pipeline import Interval, build_gold, ensure_gold, run_entity
from de_core.pipeline.tables import ensure_pipeline_tables

tables_app = typer.Typer(help="Create the tables a pipeline needs", no_args_is_help=True)
run_app = typer.Typer(help="Run API and file pipelines", no_args_is_help=True)


def _dsn(dsn: str | None) -> str:
    target = dsn or os.environ.get("E1BANK_DSN")
    if not target:
        raise typer.BadParameter("pass --dsn or set E1BANK_DSN")
    return target


def _when(value: str) -> date | datetime:
    try:
        return datetime.fromisoformat(value)
    except ValueError as exc:
        raise typer.BadParameter(f"{value!r} is not an ISO date or datetime") from exc


@tables_app.command("ensure")
def ensure_cmd(
    path: Path,
    dsn: str | None = typer.Option(None, help="Postgres DSN; defaults to E1BANK_DSN"),
) -> None:
    """Create or evolve every entity's bronze, silver, staging, quarantine and gold tables."""
    target = _dsn(dsn)
    try:
        loaded = load_config(path, require_env=False)
        with connect(target, autocommit=True) as conn:
            reports = ensure_pipeline_tables(conn, loaded.config)
            ensure_gold(conn, loaded)
    except DeCoreError as exc:
        raise fail("tables ensure failed", exc) from exc
    for r in reports:
        added = sum(len(v) for v in r.columns_added.values())
        typer.echo(f"{r.entity}: created {len(r.created)}, columns added {added}")


@run_app.command("entity")
def run_entity_cmd(
    path: Path,
    entity: str,
    mode: str = typer.Option("api", help="api (http settings) or bulk (full file)"),
    start: str | None = typer.Option(None, help="interval start (ISO)"),
    end: str | None = typer.Option(None, help="interval end (ISO)"),
    dsn: str | None = typer.Option(None, help="Postgres DSN; defaults to E1BANK_DSN"),
    allow_bulk_reload: bool = typer.Option(
        False, "--allow-bulk-reload", help="load a bulk file into a non-empty silver table"
    ),
) -> None:
    """Extract ENTITY into bronze and load silver; exits with the run's return code."""
    if mode not in ("api", "bulk"):
        raise typer.BadParameter("mode must be api or bulk")
    interval: Interval | None = None
    if end is not None:
        until = _when(end)
        interval = (_when(start) if start else until, until)
    target = _dsn(dsn)
    run_mode: Literal["api", "bulk"] = "api" if mode == "api" else "bulk"
    try:  # run_entity closes its run with code 4 before an error reaches here
        loaded = load_config(path)
        with connect(target, autocommit=True) as conn:
            result = run_entity(
                conn,
                loaded,
                entity,
                mode=run_mode,
                interval=interval,
                allow_bulk_reload=allow_bulk_reload,
            )
    except DeCoreError as exc:
        raise fail("pipeline entity failed", exc) from exc
    typer.echo(
        f"run {result.run_id}: code {int(result.return_code)}, landed {result.landed}, "
        f"merged {result.merged}, quarantined {result.quarantined}"
    )
    raise typer.Exit(code=int(result.return_code))


@run_app.command("gold")
def run_gold_cmd(
    path: Path,
    dsn: str | None = typer.Option(None, help="Postgres DSN; defaults to E1BANK_DSN"),
) -> None:
    """Refresh the pipeline's gold tables from silver rows changed since the last gold run."""
    target = _dsn(dsn)
    try:
        loaded = load_config(path)
        with connect(target, autocommit=True) as conn:
            run_id, code = build_gold(conn, loaded)
    except DeCoreError as exc:
        raise fail("pipeline gold failed", exc) from exc
    typer.echo(f"gold run {run_id}: code {int(code)}")
    raise typer.Exit(code=int(code))
