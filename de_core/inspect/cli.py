"""``de-inspect``: serve the inspector API (``serve``) or build the demo database (``demo``).

::

    de-inspect demo --dsn postgresql://postgres@localhost:5432/e1_inspect_demo --create
    INSPECT_DSN=postgresql://postgres@localhost:5432/e1_inspect_demo de-inspect serve --port 8090
"""

from __future__ import annotations

import os
from typing import Annotated

import typer

from de_core.cli_support import ReturnCodeGroup
from de_core.inspect.demo import demo_command

app = typer.Typer(
    cls=ReturnCodeGroup,
    help="Pipeline Inspector (read-only API and demo database)",
    no_args_is_help=True,
)
app.command("demo")(demo_command)


@app.command()
def serve(
    host: Annotated[str, typer.Option(help="interface to bind")] = "127.0.0.1",
    port: Annotated[int, typer.Option(help="port to listen on")] = 8090,
    dsn: Annotated[
        str | None, typer.Option(help="database to inspect (default: INSPECT_DSN, else E1BANK_DSN)")
    ] = None,
    reload: Annotated[bool, typer.Option(help="reload on code changes (development)")] = False,
) -> None:
    """Serve the API at /api/v1/inspect (and the built app at /inspect when present)."""
    try:
        import uvicorn
    except ImportError as exc:  # pragma: no cover - api extra not installed
        typer.echo('install the api extra: pip install -e ".[api]"', err=True)
        raise typer.Exit(4) from exc
    if dsn:
        os.environ["INSPECT_DSN"] = dsn
    uvicorn.run(
        "de_core.inspect.api:create_app",
        factory=True,
        host=host,
        port=port,
        reload=reload,
    )


if __name__ == "__main__":  # pragma: no cover
    app()
