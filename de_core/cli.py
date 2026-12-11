"""Command-line entry point: ``engine db``, ``config``, ``tables``, ``run`` and ``match``."""

import typer

from de_core.config.cli import app as config_app
from de_core.pipeline.cli import run_app, tables_app
from de_core.state.cli import app as db_app

app = typer.Typer(help="de_core pipeline engine", no_args_is_help=True)
app.add_typer(db_app, name="db")
app.add_typer(config_app, name="config")
app.add_typer(tables_app, name="tables")
app.add_typer(run_app, name="run")

try:  # epic commands are optional: de_core works without e1 or its match extra installed
    from e1.p5.cli import app as match_app
except ImportError:  # pragma: no cover - depends on installed extras
    pass
else:
    app.add_typer(match_app, name="match")


@app.callback()
def main() -> None:
    """Run pipelines defined by pipeline.yaml files."""


@app.command()
def version() -> None:
    """Print the de_core version."""
    from de_core import __version__

    typer.echo(__version__)


if __name__ == "__main__":  # pragma: no cover
    app()
