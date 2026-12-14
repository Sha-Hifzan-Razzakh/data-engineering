"""``engine run <pipeline.yaml>``: one full pipeline run; exits with the run's return code."""

from __future__ import annotations

import importlib
import os
from datetime import datetime
from pathlib import Path
from typing import Annotated

import typer

from de_core.config import load_config
from de_core.errors import ConfigError, DeCoreError, ReturnCode

#: Epic modules that register gold steps with the engine (optional: de_core runs without them).
GOLD_STEP_MODULES = ("e1.p1.engine_steps",)


def _register_gold_steps() -> None:
    for name in GOLD_STEP_MODULES:
        try:
            importlib.import_module(name)
        except ImportError:  # pragma: no cover - epic code not installed
            continue


def _ts(value: str | None) -> datetime | None:
    if value is None:
        return None
    try:
        return datetime.fromisoformat(value)
    except ValueError as exc:
        raise typer.BadParameter(f"not an ISO timestamp: {value}") from exc


def run(
    pipeline: Annotated[Path, typer.Argument(exists=True, dir_okay=False, help="pipeline.yaml")],
    from_: Annotated[
        str | None,
        typer.Option("--from", help="Backfill: read changes after this ISO timestamp"),
    ] = None,
    to: Annotated[
        str | None, typer.Option("--to", help="Backfill: read changes up to this ISO timestamp")
    ] = None,
    rebuild_layer: Annotated[
        str | None,
        typer.Option("--rebuild-layer", help="gold (from silver) or silver (from bronze)"),
    ] = None,
    no_resume: Annotated[
        bool, typer.Option("--no-resume", help="Start a new run even if the last one failed")
    ] = False,
    target_dsn: Annotated[
        str | None, typer.Option("--target-dsn", help="Target database (default: E1BANK_DSN)")
    ] = None,
    source_dsn: Annotated[
        str | None, typer.Option("--source-dsn", help="Source database (default: the config's)")
    ] = None,
) -> None:
    """Run the pipeline once: lock, drift check, extract, silver, gold, watermark, close."""
    from de_core.engine.run import run_pipeline

    if rebuild_layer not in (None, "gold", "silver"):
        raise typer.BadParameter("--rebuild-layer is gold or silver")
    dsn = target_dsn or os.environ.get("E1BANK_DSN")
    if not dsn:
        raise typer.BadParameter("pass --target-dsn or set E1BANK_DSN")
    env = {**os.environ}
    env.setdefault("E1BANK_DSN", dsn)
    _register_gold_steps()
    try:
        result = run_pipeline(
            load_config(pipeline, env=env),
            dsn=dsn,
            source_dsn=source_dsn,
            backfill_from=_ts(from_),
            backfill_to=_ts(to),
            rebuild_layer=rebuild_layer,  # type: ignore[arg-type]
            resume=not no_resume,
        )
    except (ConfigError, ValueError) as exc:
        raise typer.BadParameter(str(exc)) from exc
    except DeCoreError as exc:
        typer.echo(f"engine run failed: {exc}", err=True)
        code = exc.return_code
        raise typer.Exit(int(ReturnCode.FAILURE if code is ReturnCode.SUCCESS else code)) from exc
    except Exception as exc:
        typer.echo(f"engine run failed: {exc}", err=True)
        raise typer.Exit(int(ReturnCode.FAILURE)) from exc
    if result.mode == "skipped":
        typer.echo("another run holds the pipeline lock: skipped (return code 2)", err=True)
    else:
        resumed = f", resumed attempt {result.attempt}" if result.resumed else ""
        typer.echo(
            f"run {result.run_id} ({result.mode}{resumed}): return code {int(result.return_code)}"
        )
        if result.extract is not None:
            for e in result.extract.entities:
                typer.echo(f"extract {e.entity:16} read {e.rows_read:>9,}")
        for s in result.silver:
            for es in s.entities:
                typer.echo(f"silver  {es.entity:16} staged {es.staged:>9,}")
        if result.gold is not None:
            typer.echo(f"gold    {result.gold.steps} steps, {result.gold.rows:,} rows")
        breached = [o for o in result.observations if o.breached]
        for o in breached:
            typer.echo(
                f"observe {o.entity}:{o.metric} = {o.value} outside"
                f" [{o.expected_low}, {o.expected_high}]",
                err=True,
            )
    raise typer.Exit(int(result.return_code))
