"""Command-line entry point.

``engine run`` (P1 run lifecycle), ``db``, ``config``, ``tables``, ``pipeline`` (API pipelines:
``pipeline entity`` and ``pipeline gold``), ``extract``, ``validate``, ``reprocess``, ``silver``,
``reconcile-keys``, ``drift-check``, ``replay``, ``fx``, ``gold`` and ``match``.

Exit status: a command's return code (0-4); 64 for a usage error; 4 for a configuration error
or any other uncaught error (one line; ``DE_DEBUG=1`` prints the traceback). See
:mod:`de_core.cli_support`.
"""

import typer

from de_core.cli_support import ReturnCodeGroup
from de_core.config.cli import app as config_app
from de_core.engine.cli import backfill_app, run
from de_core.load.cli import extract
from de_core.pipeline.cli import run_app as pipeline_app
from de_core.pipeline.cli import tables_app
from de_core.silver.cli import drift_check, reconcile_keys, silver
from de_core.state.cli import app as db_app
from de_core.validate.cli import reprocess, validate

app = typer.Typer(cls=ReturnCodeGroup, help="de_core pipeline engine", no_args_is_help=True)
app.add_typer(db_app, name="db")
app.add_typer(config_app, name="config")
app.add_typer(tables_app, name="tables")
app.add_typer(pipeline_app, name="pipeline")
app.add_typer(backfill_app, name="backfill")
app.command("run")(run)
app.command("extract")(extract)
app.command("validate")(validate)
app.command("reprocess")(reprocess)
app.command("silver")(silver)
app.command("reconcile-keys")(reconcile_keys)
app.command("drift-check")(drift_check)

try:  # epic code is optional: de_core runs without it
    from e1.replay.cli import app as replay_app
except ImportError:  # pragma: no cover
    pass
else:
    app.add_typer(replay_app, name="replay")

try:
    from e1.p1.cli import fx_app, gold_app
except ImportError:  # pragma: no cover
    pass
else:
    app.add_typer(fx_app, name="fx")
    app.add_typer(gold_app, name="gold")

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
