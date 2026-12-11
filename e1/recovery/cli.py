"""Command line for the recovery jobs (used by spark/e1_p6/src tasks)."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime

import typer

from e1.recovery import backup, restore, retention
from e1.recovery.gov_tables import render_ddl, statements
from e1.recovery.sql import SparkRunner, SqlRunner

app = typer.Typer(help="Epic 1 recovery: backups, retention, restore drills", no_args_is_help=True)


def _spark_runner() -> SqlRunner:  # pragma: no cover - needs a Spark session
    from pyspark.sql import SparkSession

    return SparkRunner(SparkSession.builder.getOrCreate())


def ensure_tables(runner: SqlRunner, catalog: str) -> None:
    """Create the recovery schemas and log tables if missing."""
    for stmt in statements(render_ddl(), catalog):
        runner.execute(stmt.rstrip(";"))


def _today() -> date:
    return datetime.now(UTC).date()


@app.command("backup")
def backup_cmd(  # pragma: no cover - thin wrapper
    catalog: str = typer.Option(..., help="e1_bank_dev or e1_bank_prod"),
    keep_days: int = typer.Option(backup.DEFAULT_KEEP_DAYS, help="Nightly clones to keep"),
) -> None:
    """Deep-clone every gold table, then drop expired clones."""
    runner = _spark_runner()
    ensure_tables(runner, catalog)
    rows = backup.run_backup(runner, catalog, _today())
    dropped = backup.prune_backups(runner, catalog, _today(), keep_days)
    typer.echo(json.dumps({"cloned": [r.clone_table for r in rows], "dropped": dropped}))


@app.command("retention")
def retention_cmd(  # pragma: no cover - thin wrapper
    catalog: str = typer.Option(...),
    dry_run: bool = typer.Option(True, "--dry-run/--execute", help="Count only (default)"),
) -> None:
    """Purge rows past their retention class; dry run unless --execute."""
    runner = _spark_runner()
    ensure_tables(runner, catalog)
    results = retention.run_retention(runner, catalog, _today(), dry_run=dry_run)
    typer.echo(json.dumps({r.table_full_name: r.rows_deleted for r in results}))


@app.command("drill")
def drill_cmd(  # pragma: no cover - thin wrapper
    catalog: str = typer.Option(...),
    table: list[str] | None = typer.Option(None, help="Tables to restore"),  # noqa: B008
) -> None:
    """Restore tables from their latest clone, verify and time them; fail if any check fails."""
    table = table or ["gold.fact_transaction"]
    runner = _spark_runner()
    ensure_tables(runner, catalog)
    results = [restore.run_drill(runner, catalog, t) for t in table]
    for r in results:
        typer.echo(
            f"{r.table_full_name}: passed={r.passed} rto={r.duration_minutes}m "
            f"rpo={r.rpo_minutes}m notes={r.notes}"
        )
    if not all(r.passed for r in results):
        raise typer.Exit(code=1)


if __name__ == "__main__":  # pragma: no cover
    app()
