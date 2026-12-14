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


# --------------------------------------------------------------------------- backfill

backfill_app = typer.Typer(
    help="Backfills: register, run, track and verify (ctl.backfill)", no_args_is_help=True
)

DsnOption = Annotated[
    str | None, typer.Option("--target-dsn", help="Warehouse database (default: E1BANK_DSN)")
]


def _dsn(value: str | None) -> str:
    dsn = value or os.environ.get("E1BANK_DSN")
    if not dsn:
        raise typer.BadParameter("pass --target-dsn or set E1BANK_DSN")
    return dsn


def _day(value: str) -> datetime:
    try:
        return datetime.strptime(value, "%Y-%m-%d")
    except ValueError as exc:
        raise typer.BadParameter(f"not a YYYY-MM-DD date: {value}") from exc


def _print_status(st: object) -> None:
    from de_core.engine.backfill import BackfillStatus

    assert isinstance(st, BackfillStatus)
    dup = "-" if st.duplicate_keys is None else f"{st.duplicate_keys:,}"
    typer.echo(
        f"backfill {st.backfill_id} {st.dag_id} {st.from_date}..{st.to_date}: {st.status}"
        f" ({st.intervals_succeeded}/{st.intervals_total} done, {st.intervals_failed} failed,"
        f" max {st.max_parallel} parallel, duplicate keys {dup})"
    )


@backfill_app.command("create")
def backfill_create(
    dag_id: Annotated[str, typer.Option("--dag-id", help="DAG to backfill")],
    from_date: Annotated[str, typer.Option("--from-date", help="First day, YYYY-MM-DD")],
    to_date: Annotated[str, typer.Option("--to-date", help="Last day, YYYY-MM-DD")],
    max_parallel: Annotated[int, typer.Option("--max-parallel", min=1, max=16)] = 3,
    requested_by: Annotated[
        str | None, typer.Option("--requested-by", help="Who asked (default: $USER)")
    ] = None,
    notes: Annotated[str | None, typer.Option(help="Why this backfill")] = None,
    target_dsn: DsnOption = None,
) -> None:
    """Register a backfill: one pending interval per day. Prints the matching Airflow command."""
    import psycopg

    from de_core.engine.backfill import create_backfill

    who = requested_by or os.environ.get("USER") or "unknown"
    with psycopg.connect(_dsn(target_dsn), autocommit=True) as conn:
        bid = create_backfill(
            conn,
            dag_id=dag_id,
            from_date=_day(from_date).date(),
            to_date=_day(to_date).date(),
            requested_by=who,
            max_parallel=max_parallel,
            notes=notes,
        )
    typer.echo(f"backfill {bid} registered")
    typer.echo(
        f"run it in Airflow: airflow backfill create --dag-id {dag_id} --from-date {from_date}"
        f" --to-date {to_date} --max-active-runs {max_parallel}"
    )
    typer.echo(f"or locally:       engine backfill run {bid} --task <module.callable>")


@backfill_app.command("run")
def backfill_run(
    backfill_id: Annotated[int, typer.Argument(help="Backfill id from `backfill create`")],
    task: Annotated[
        str, typer.Option("--task", help="Dotted DAG task callable, e.g. e1.p2.cfpb.load")
    ],
    only_failed: Annotated[bool, typer.Option("--only-failed", help="Rerun failed only")] = False,
    max_parallel: Annotated[int | None, typer.Option("--max-parallel", min=1, max=16)] = None,
    target_dsn: DsnOption = None,
) -> None:
    """Run the backfill's intervals through a task callable, up to max_parallel at once."""
    from de_core.engine.backfill import run_backfill

    module_name, _, attr = task.rpartition(".")
    if not module_name:
        raise typer.BadParameter("--task is module.callable")
    try:
        fn = getattr(importlib.import_module(module_name), attr)
    except (ImportError, AttributeError) as exc:
        raise typer.BadParameter(f"cannot import {task}: {exc}") from exc
    dsn = _dsn(target_dsn)
    st = run_backfill(
        dsn,
        backfill_id,
        fn,
        only_failed=only_failed,
        max_parallel=max_parallel,
        task_params={"dsn": dsn},
    )
    _print_status(st)
    raise typer.Exit(0 if st.intervals_failed == 0 else int(ReturnCode.FAILURE))


@backfill_app.command("record")
def backfill_record(
    backfill_id: Annotated[int, typer.Argument()],
    interval_start: Annotated[str, typer.Option("--interval-start", help="ISO timestamp")],
    return_code: Annotated[int, typer.Option("--return-code", min=0, max=4)],
    error: Annotated[str | None, typer.Option(help="Error text for a failure")] = None,
    target_dsn: DsnOption = None,
) -> None:
    """Record one interval's outcome (for intervals run by Airflow)."""
    import psycopg

    from de_core.engine.backfill import record_interval

    start = _ts(interval_start)
    assert start is not None
    with psycopg.connect(_dsn(target_dsn), autocommit=True) as conn:
        status = record_interval(conn, backfill_id, start, return_code=return_code, error=error)
    typer.echo(f"interval {interval_start}: {status}")


@backfill_app.command("status")
def backfill_status(
    backfill_id: Annotated[int, typer.Argument()],
    target_dsn: DsnOption = None,
) -> None:
    """Show a backfill and every interval's outcome; failed ones are the rerun list."""
    import psycopg

    from de_core.engine.backfill import get_status

    with psycopg.connect(_dsn(target_dsn), autocommit=True) as conn:
        st = get_status(conn, backfill_id)
    _print_status(st)
    for i in st.intervals:
        code = "-" if i.return_code is None else str(i.return_code)
        err = f"  {i.error}" if i.error else ""
        typer.echo(f"  {i.interval_start.isoformat()}  {i.status:12} code {code}{err}")


@backfill_app.command("list")
def backfill_list(
    dag_id: Annotated[str | None, typer.Option("--dag-id")] = None,
    limit: Annotated[int, typer.Option(min=1, max=500)] = 20,
    target_dsn: DsnOption = None,
) -> None:
    """List recent backfills, newest first."""
    import psycopg

    from de_core.engine.backfill import list_backfills

    with psycopg.connect(_dsn(target_dsn), autocommit=True) as conn:
        for st in list_backfills(conn, dag_id, limit):
            _print_status(st)


@backfill_app.command("verify")
def backfill_verify(
    backfill_id: Annotated[int, typer.Argument()],
    table: Annotated[
        list[str],
        typer.Option("--table", help="schema.table:key1,key2 (repeatable)"),
    ],
    target_dsn: DsnOption = None,
) -> None:
    """Count duplicate natural keys in the loaded tables and store the total on the backfill."""
    import psycopg

    from de_core.engine.backfill import verify

    checks: list[tuple[str, list[str]]] = []
    for spec in table:
        name, _, keys = spec.partition(":")
        if not keys:
            raise typer.BadParameter(f"--table {spec}: use schema.table:key1,key2")
        checks.append((name, [k.strip() for k in keys.split(",") if k.strip()]))
    with psycopg.connect(_dsn(target_dsn), autocommit=True) as conn:
        total = verify(conn, backfill_id, checks)
    typer.echo(f"duplicate natural keys: {total}")
    raise typer.Exit(0 if total == 0 else int(ReturnCode.QUALITY_THRESHOLD_BREACHED))
