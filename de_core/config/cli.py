"""``engine config`` commands: validate a pipeline.yaml or apply it to the ``ctl`` tables."""

from __future__ import annotations

import os
from pathlib import Path

import typer

from de_core.config.apply import apply as apply_config
from de_core.config.loader import load_config
from de_core.db import connect
from de_core.errors import ConfigError

app = typer.Typer(help="Pipeline configuration", no_args_is_help=True)


@app.command()
def validate(path: Path) -> None:
    """Validate PATH and print its config hash (environment variables may be unset)."""
    try:
        loaded = load_config(path, require_env=False)
    except ConfigError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(code=1) from exc
    cfg = loaded.config
    typer.echo(f"{cfg.pipeline.id}: {len(cfg.entities)} entities, hash {loaded.config_hash}")


@app.command("apply")
def apply_cmd(
    path: Path,
    dsn: str | None = typer.Option(None, help="Postgres DSN; defaults to E1BANK_DSN"),
    create_tables: bool = typer.Option(
        False, "--create-tables", help="also create or evolve each entity's tables"
    ),
) -> None:
    """Validate PATH and write it into ctl.pipeline, pipeline_entity, column_map, quality_rule."""
    target = dsn or os.environ.get("E1BANK_DSN")
    if not target:
        raise typer.BadParameter("pass --dsn or set E1BANK_DSN")
    try:
        loaded = load_config(path, require_env=False)
    except ConfigError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(code=1) from exc
    with connect(target) as conn:
        result = apply_config(conn, loaded)
        if create_tables:
            from de_core.pipeline.tables import ensure_pipeline_tables

            reports = ensure_pipeline_tables(conn, loaded.config)
            conn.commit()
            typer.echo(f"tables ensured for {len(reports)} entities")
    typer.echo(
        f"applied {result.pipeline_id}: {result.entities} entities, {result.columns} columns,"
        f" {result.rules} rules (hash {result.config_hash[:12]})"
    )
