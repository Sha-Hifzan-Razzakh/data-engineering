"""``engine db`` commands: apply or roll back the migrations, logging each revision."""

from __future__ import annotations

import os

import typer

from de_core.state import migrate

app = typer.Typer(help="Database migrations", no_args_is_help=True)


def _dsn(dsn: str | None) -> str:
    value = dsn or os.environ.get("E1BANK_DSN")
    if not value:
        raise typer.BadParameter("pass --dsn or set E1BANK_DSN")
    return value


@app.command()
def upgrade(
    revision: str = typer.Argument("head"),
    dsn: str | None = typer.Option(None, help="Postgres DSN; defaults to E1BANK_DSN"),
) -> None:
    """Apply migrations up to REVISION (prints each revision it applies)."""
    migrate.upgrade(_dsn(dsn), revision, log=True)


@app.command()
def downgrade(
    revision: str = typer.Argument("base"),
    dsn: str | None = typer.Option(None, help="Postgres DSN; defaults to E1BANK_DSN"),
) -> None:
    """Roll migrations back to REVISION (prints each revision it removes)."""
    migrate.downgrade(_dsn(dsn), revision, log=True)
