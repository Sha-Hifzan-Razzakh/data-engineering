"""``engine fx bootstrap``, ``engine gold dims`` and ``engine gold facts``."""

from __future__ import annotations

import os
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date, datetime
from pathlib import Path
from typing import Annotated

import typer

from de_core.config import LoadedConfig, load_config
from de_core.errors import DeCoreError, LockNotAcquiredError, ReturnCode

fx_app = typer.Typer(help="ECB reference rates to daily AED rates", no_args_is_help=True)
gold_app = typer.Typer(help="Gold layer builds", no_args_is_help=True)

PipelineOpt = Annotated[
    Path, typer.Option("--pipeline", "-p", exists=True, dir_okay=False, help="pipeline.yaml")
]
DsnOpt = Annotated[str | None, typer.Option("--target-dsn", help="Where silver and gold live")]


def _dsn(value: str | None) -> str:
    dsn = value or os.environ.get("E1BANK_DSN")
    if not dsn:
        raise typer.BadParameter("pass --target-dsn or set E1BANK_DSN")
    return dsn


def _load(pipeline: Path, dsn: str) -> LoadedConfig:
    """Load the pipeline; ``${E1BANK_DSN}`` falls back to the target DSN."""
    env = {**os.environ}
    env.setdefault("E1BANK_DSN", dsn)
    return load_config(pipeline, env=env)


@contextmanager
def _locked(loaded: LoadedConfig, dsn: str, what: str) -> Iterator[None]:
    """Hold the pipeline's run lock (shared with ``engine run``); exit 2 if a run holds it."""
    from de_core.engine.lock import pipeline_lock

    try:
        with pipeline_lock(dsn, loaded.config.pipeline.id):
            yield
    except LockNotAcquiredError as exc:
        typer.echo(f"{what} skipped: {exc}", err=True)
        raise typer.Exit(int(ReturnCode.NO_NEW_DATA)) from exc


def _date(value: str | None, default: date) -> date:
    return default if value is None else datetime.strptime(value, "%Y-%m-%d").date()


@fx_app.command("bootstrap")
def bootstrap(
    pipeline: PipelineOpt,
    csv: Annotated[
        Path | None,
        typer.Option("--csv", exists=True, dir_okay=False, help="ECB csvdata file (offline)"),
    ] = None,
    start: Annotated[str | None, typer.Option(help="First day, YYYY-MM-DD")] = None,
    end: Annotated[str | None, typer.Option(help="Last day, YYYY-MM-DD")] = None,
    target_dsn: DsnOpt = None,
) -> None:
    """Load ECB USD and CZK rates and derive AED rates for every calendar day."""
    from e1.p1 import fx
    from e1.p1.gold_dims import load_fx

    try:
        dsn = _dsn(target_dsn)
        result = load_fx(
            _load(pipeline, dsn),
            dsn=dsn,
            start=_date(start, fx.DEFAULT_START),
            end=_date(end, fx.DEFAULT_END),
            csv_path=csv,
        )
    except DeCoreError as exc:
        typer.echo(f"fx bootstrap failed: {exc}", err=True)
        raise typer.Exit(int(ReturnCode.FAILURE)) from exc
    res = result.fx
    assert res is not None
    typer.echo(
        f"run {result.run_id}: {res.observations} ECB observations, {res.rows} daily rows,"
        f" inserted {res.inserted}, updated {res.updated}"
    )


@gold_app.command("dims")
def dims(
    pipeline: PipelineOpt,
    as_of: Annotated[
        str | None, typer.Option("--as-of", help="Age-band date (default: replay clock)")
    ] = None,
    target_dsn: DsnOpt = None,
) -> None:
    """Build dim_date, dim_district, dim_client and dim_account (SCD Type 1)."""
    from e1.p1.gold_dims import build_dims

    try:
        dsn = _dsn(target_dsn)
        loaded = _load(pipeline, dsn)
        with _locked(loaded, dsn, "gold dims"):
            result = build_dims(
                loaded, dsn=dsn, as_of=None if as_of is None else _date(as_of, date.today())
            )
    except DeCoreError as exc:
        typer.echo(f"gold dims failed: {exc}", err=True)
        raise typer.Exit(int(ReturnCode.FAILURE)) from exc
    typer.echo(f"run {result.run_id} (as of {result.as_of.isoformat()})")
    for s in result.steps:
        typer.echo(
            f"{s.step:22} {s.table:18} inserted {s.inserted:>6,}  updated {s.updated:>6,}"
            f"  inferred {s.inferred:>4,}"
        )


@gold_app.command("facts")
def facts(
    pipeline: PipelineOpt,
    as_of: Annotated[
        str | None,
        typer.Option(
            "--as-of", help="Snapshot the balances up to this day (default: replay clock)"
        ),
    ] = None,
    target_dsn: DsnOpt = None,
) -> None:
    """Bring fact_transaction, the balance and loan snapshots and agg_account_month up to date."""
    from e1.p1.gold_facts import build_facts

    try:
        dsn = _dsn(target_dsn)
        loaded = _load(pipeline, dsn)
        with _locked(loaded, dsn, "gold facts"):
            result = build_facts(
                loaded, dsn=dsn, as_of=None if as_of is None else _date(as_of, date.today())
            )
    except DeCoreError as exc:
        typer.echo(f"gold facts failed: {exc}", err=True)
        raise typer.Exit(int(ReturnCode.FAILURE)) from exc
    typer.echo(
        f"run {result.run_id} (silver runs {result.since + 1}..{result.silver_run_id},"
        f" snapshot through {result.clock.isoformat()}): return code {int(result.return_code)}"
    )
    for s in result.steps:
        typer.echo(f"{s.step:32} {s.table:34} {s.rows:>10,}")
    for r in result.reconciliation:
        state = "matches" if r.matches else "MISMATCH"
        typer.echo(
            f"reconcile {r.entity:16} silver {r.silver_rows:>9,} {r.silver_total:>18,}"
            f"  gold {r.gold_rows:>9,} {r.gold_total:>18,}  {state}"
        )
    if result.return_code not in (ReturnCode.SUCCESS, ReturnCode.NO_NEW_DATA):
        raise typer.Exit(int(result.return_code))
