"""``replay`` commands: init, advance, status, mounted as ``engine replay`` (de_core/cli.py)."""

from __future__ import annotations

import logging
import os
from pathlib import Path
from typing import Annotated

import typer

from e1.replay import engine

app = typer.Typer(help="Berka core-banking replay into src", no_args_is_help=True)


def _dsn(dsn: str | None) -> str:
    value = dsn or os.environ.get("E1BANK_DSN")
    if not value:
        raise typer.BadParameter("pass --dsn or set E1BANK_DSN")
    return value


DsnOption = Annotated[str | None, typer.Option("--dsn", help="Postgres DSN (default: $E1BANK_DSN)")]


@app.callback()
def main() -> None:
    """Replay the Berka bank into the src schema, one day per transaction."""
    logging.basicConfig(level=logging.INFO, format="%(message)s")


@app.command()
def init(
    data_dir: Annotated[Path, typer.Option("--data-dir", exists=True, file_okay=False)],
    reset: Annotated[bool, typer.Option("--reset", help="Wipe src and staging first")] = False,
    dsn: DsnOption = None,
) -> None:
    """Stage the eight Berka files and set the replay clock to the day before the first account."""
    try:
        counts = engine.init(_dsn(dsn), data_dir, reset=reset)
    except engine.ReplayError as exc:
        raise typer.BadParameter(str(exc)) from exc
    for entity, count in counts.items():
        typer.echo(f"{entity:15} {count:>9,}")


@app.command()
def advance(
    days: Annotated[int, typer.Option("--days", min=1, help="Replay days to move forward")] = 1,
    dsn: DsnOption = None,
) -> None:
    """Replay the next N days into src (one transaction per day)."""
    try:
        replayed = engine.advance(_dsn(dsn), days)
    except engine.ReplayError as exc:
        raise typer.BadParameter(str(exc)) from exc
    if replayed:
        typer.echo(f"replayed {len(replayed)} day(s): {replayed[0]} to {replayed[-1]}")
    else:
        typer.echo("nothing to replay: the clock is at the last staged day")


@app.command("prune-outbox")
def prune_outbox(
    older_than_days: Annotated[
        int, typer.Option("--older-than-days", min=0, help="Keep this many replay days")
    ] = 7,
    dsn: DsnOption = None,
) -> None:
    """Delete outbox events older than N replay days (Debezium has already published them)."""
    try:
        deleted = engine.prune_outbox(_dsn(dsn), older_than_days)
    except engine.ReplayError as exc:
        raise typer.BadParameter(str(exc)) from exc
    typer.echo(f"pruned {deleted:,} outbox row(s)")


@app.command()
def status(dsn: DsnOption = None) -> None:
    """Show the replay clock and how much is left."""
    try:
        current = engine.status(_dsn(dsn))
    except engine.ReplayError as exc:
        raise typer.BadParameter(str(exc)) from exc
    typer.echo(f"replay date      {current.replay_date}")
    typer.echo(f"staged range     {current.first_date} to {current.last_date}")
    typer.echo(f"days remaining   {current.days_remaining}")
    typer.echo(f"transactions     {current.src_transactions:,} of {current.staged_transactions:,}")


if __name__ == "__main__":  # pragma: no cover
    app()
