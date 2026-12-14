"""``engine silver``, ``engine reconcile-keys`` and ``engine drift-check``."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Annotated

import psycopg
import typer

from de_core.config import load_config
from de_core.errors import ConfigError, DeCoreError, ReturnCode, SchemaDriftError

PipelineOpt = Annotated[
    Path, typer.Option("--pipeline", "-p", exists=True, dir_okay=False, help="pipeline.yaml")
]
DsnOpt = Annotated[
    str | None, typer.Option("--target-dsn", help="Where bronze, silver and ctl live")
]
SourceOpt = Annotated[
    str | None, typer.Option("--source-dsn", help="Source database (default: source.connection)")
]
EntityOpt = Annotated[
    list[str] | None, typer.Option("--entity", "-e", help="Only these entities (repeatable)")
]


def _dsn(value: str | None) -> str:
    dsn = value or os.environ.get("E1BANK_DSN")
    if not dsn:
        raise typer.BadParameter("pass --target-dsn or set E1BANK_DSN")
    return dsn


def silver(
    pipeline: PipelineOpt,
    run_id: Annotated[
        int | None, typer.Option("--run-id", help="Bronze rows of this run (default: latest)")
    ] = None,
    entity: EntityOpt = None,
    target_dsn: DsnOpt = None,
    source_dsn: SourceOpt = None,
    skip_drift_check: Annotated[
        bool, typer.Option("--skip-drift-check", help="Don't compare the source with the contract")
    ] = False,
    from_stage: Annotated[
        bool,
        typer.Option("--from-stage", help="Use the existing source stages (after reprocess)"),
    ] = False,
) -> None:
    """Validate, transform, deduplicate and MERGE a run's bronze rows into silver."""
    from de_core.silver.run import run_silver

    dsn = _dsn(target_dsn)
    try:
        result = run_silver(
            load_config(pipeline),
            dsn=dsn,
            run_id=run_id,
            entities=entity or None,
            source_dsn=source_dsn,
            check_schema=not skip_drift_check,
            from_stage=from_stage,
        )
    except SchemaDriftError as exc:
        typer.echo(f"schema drift, nothing loaded: {exc}", err=True)
        raise typer.Exit(int(ReturnCode.FAILURE)) from exc
    except ConfigError as exc:
        raise typer.BadParameter(str(exc)) from exc
    except DeCoreError as exc:
        typer.echo(f"silver failed: {exc}", err=True)
        raise typer.Exit(int(ReturnCode.FAILURE)) from exc
    typer.echo(f"run {result.run_id}")
    for e in result.entities:
        warn = ", ".join(f"{k} {v:,}" for k, v in sorted(e.warnings.items()))
        typer.echo(
            f"{e.entity:15} bronze {e.bronze_rows:>9,}  quarantined {e.quarantined:>7,}"
            f"  inserted {e.inserted:>9,}  updated {e.updated:>7,}  unchanged {e.unchanged:>9,}"
            f"  code {int(e.return_code)}" + (f"  warnings: {warn}" if warn else "")
        )
    typer.echo(f"return code {int(result.return_code)}")
    raise typer.Exit(int(result.return_code) if result.return_code >= 3 else 0)


def reconcile_keys(
    pipeline: PipelineOpt,
    entity: EntityOpt = None,
    target_dsn: DsnOpt = None,
    source_dsn: SourceOpt = None,
    allow_empty: Annotated[
        bool, typer.Option("--allow-empty", help="Accept an empty source key set")
    ] = False,
) -> None:
    """Flag silver rows whose key no longer exists at the source (and clear returning ones)."""
    from de_core.silver.keys import reconcile_keys as run

    dsn = _dsn(target_dsn)
    try:
        run_id, results = run(
            load_config(pipeline),
            dsn=dsn,
            source_dsn=source_dsn,
            entities=entity or None,
            allow_empty=allow_empty,
        )
    except ConfigError as exc:
        raise typer.BadParameter(str(exc)) from exc
    except DeCoreError as exc:
        typer.echo(f"reconcile-keys failed: {exc}", err=True)
        raise typer.Exit(int(ReturnCode.FAILURE)) from exc
    typer.echo(f"run {run_id}")
    for r in results:
        typer.echo(
            f"{r.entity:15} source keys {r.source_keys:>9,}  silver {r.silver_rows:>9,}"
            f"  missing {r.missing:>6,}  deleted {r.deleted:>6,}  revived {r.revived:>6,}"
            f"  ({r.mode})"
        )


def drift_check(
    pipeline: PipelineOpt,
    entity: EntityOpt = None,
    source_dsn: SourceOpt = None,
) -> None:
    """Compare the live source with contract.yaml; exit 4 on a breaking change."""
    from de_core.silver.drift import check_drift

    loaded = load_config(pipeline)
    selected = [
        e
        for e in loaded.config.resolved_entities()
        if e.entity.enabled and (not entity or e.name in entity)
    ]
    try:
        with psycopg.connect(source_dsn or loaded.config.source.pg_connection) as src:
            reports = check_drift(loaded, source=src, entities=selected)
    except SchemaDriftError as exc:
        typer.echo(f"breaking drift: {exc}", err=True)
        raise typer.Exit(int(ReturnCode.FAILURE)) from exc
    except ConfigError as exc:
        raise typer.BadParameter(str(exc)) from exc
    for r in reports:
        typer.echo(r.describe())
