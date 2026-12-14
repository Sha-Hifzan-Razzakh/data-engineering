"""``engine match``: run counterparty matching and work the review queue.

engine match run
engine match review list [--status open]
engine match review accept <review_id> --by <name> --reason <text>
engine match review reject <review_id> --by <name> --reason <text>
engine match review undo   <review_id> --by <name> --reason <text>
"""

from __future__ import annotations

import getpass

import psycopg
import typer

from e1.p2.common import target_dsn
from e1.p5.common import pipeline_path
from e1.p5.match import run_match
from e1.p5.match_config import load_match_config
from e1.p5.review import Decision, ReviewError, decide, list_reviews, undo

app = typer.Typer(help="Counterparty matching (P5)", no_args_is_help=True)
review_app = typer.Typer(help="Work the match review queue", no_args_is_help=True)
app.add_typer(review_app, name="review")

DsnOption = typer.Option(None, "--dsn", help="Postgres DSN (default: E1BANK_DSN)")
ByOption = typer.Option(None, "--by", help="Reviewer name (default: the OS user)")
ReasonOption = typer.Option(..., "--reason", help="Why; required")


def _connect(dsn: str | None) -> psycopg.Connection:
    return psycopg.connect(target_dsn(dsn), autocommit=True)


@app.command("run")
def run_command(dsn: str | None = DsnOption) -> None:
    """Run the full matching pipeline once; exits with its return code."""
    with _connect(dsn) as conn:
        result = run_match(conn, load_match_config(pipeline_path("match")))
    typer.echo(f"run {result.run_id}: return code {int(result.return_code)}")
    raise typer.Exit(int(result.return_code))


@review_app.command("list")
def list_command(
    status: str = typer.Option("open", help="open, decided or expired"),
    limit: int = typer.Option(50, min=1),
    dsn: str | None = DsnOption,
) -> None:
    """Show reviews, highest score first."""
    with _connect(dsn) as conn:
        rows = list_reviews(conn, status, limit)
    if not rows:
        typer.echo(f"no {status} reviews")
        return
    for r in rows:
        score = "-" if r["total_score"] is None else f"{r['total_score']:.4f}"
        typer.echo(
            f"{r['review_id']:>6}  {score}  {r['queue_reason']:<13} "
            f"{r['left_source']}:{r['left_name']}  <>  {r['right_source']}:{r['right_name']}"
        )


def _decide(
    review_id: int, decision: Decision, by: str | None, reason: str, dsn: str | None
) -> None:
    try:
        with _connect(dsn) as conn:
            decide(conn, review_id, decision, by or getpass.getuser(), reason)
    except ReviewError as exc:
        typer.echo(f"refused: {exc}", err=True)
        raise typer.Exit(1) from exc
    typer.echo(f"review {review_id}: {decision}")


@review_app.command("accept")
def accept_command(
    review_id: int,
    by: str | None = ByOption,
    reason: str = ReasonOption,
    dsn: str | None = DsnOption,
) -> None:
    """The two records are the same counterparty."""
    _decide(review_id, "match", by, reason, dsn)


@review_app.command("reject")
def reject_command(
    review_id: int,
    by: str | None = ByOption,
    reason: str = ReasonOption,
    dsn: str | None = DsnOption,
) -> None:
    """The two records are different counterparties (splits them on the next run)."""
    _decide(review_id, "no_match", by, reason, dsn)


@review_app.command("undo")
def undo_command(
    review_id: int,
    by: str | None = ByOption,
    reason: str = ReasonOption,
    dsn: str | None = DsnOption,
) -> None:
    """Withdraw this review's decision; the pair goes back to its score."""
    try:
        with _connect(dsn) as conn:
            undo(conn, review_id, by or getpass.getuser(), reason)
    except ReviewError as exc:
        typer.echo(f"refused: {exc}", err=True)
        raise typer.Exit(1) from exc
    typer.echo(f"review {review_id}: decision withdrawn")


if __name__ == "__main__":  # pragma: no cover
    app()
