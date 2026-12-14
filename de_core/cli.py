"""Command-line entry point. Subcommands are registered by later PRs."""

import typer

app = typer.Typer(help="de_core pipeline engine", no_args_is_help=True)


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
