"""``de-assist``: index the docs, ask questions, run queries and recipes (docs/assist/SPEC.md §12).

ASSIST-01 ships the entry point; the commands arrive with ASSIST-08.
"""

from __future__ import annotations

import typer

from de_assist import __version__
from de_core.cli_support import ReturnCodeGroup

app = typer.Typer(
    cls=ReturnCodeGroup,
    help="Assist: cited, timestamped answers about the E1 pipelines and their data",
    no_args_is_help=True,
)


@app.callback()
def main() -> None:
    """Assist: cited, timestamped answers about the E1 pipelines and their data."""


@app.command()
def version() -> None:
    """Print the de_assist version."""
    typer.echo(__version__)


if __name__ == "__main__":  # pragma: no cover
    app()
