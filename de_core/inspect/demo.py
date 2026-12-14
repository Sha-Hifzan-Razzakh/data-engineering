"""Build a demo database for the inspector by running the real engine over the fixture bank.

Nothing is faked in ``ctl``: every run, step, check and quarantine row is written by the engine
itself. The demo drives the P1 engine over the Berka fixture bank (``tests/e1/replay/fixtures``)
one replay stretch at a time, with synthetic ECB rates, and the P2 FDIC pipeline from its
recorded API responses (``tests/e1/p2/fixtures``, no network). It contains:

* P1 incremental runs over several replay days, one run that fails before bronze lands
  (``fail_at="extract"``, stays failed), one that fails in gold (``fail_at="gold"``) and is
  resumed by the next run (attempt 2), one run skipped because the pipeline lock was held,
  one run with a large batch carrying rows that break quarantine rules (code 1, volume
  observation breached), a quarantine reprocess that discards one row, a backfill run and a
  gold rebuild;
* two ``ctl.backfill`` rows with intervals (one partial, one running);
* P2 FDIC runs (institutions, one quarter of financials, gold).

To give the overview a week of history, each step's rows are moved back in time afterwards
(``ctl.run``, ``ctl.step_log``, checks, watermarks, ``_ingested_at`` in bronze, silver and
quarantine, ``quarantined_at`` and backfill times; only rows written by that step). That is
the only change made after the engine. Watermark values (source ``updated_at``) keep their
real times.

Run it on a fresh, empty database::

    python -m de_core.inspect.demo demo --create \
        --dsn postgresql://postgres@localhost:5432/e1_inspect_demo
"""

from __future__ import annotations

import contextlib
import logging
import tempfile
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Annotated, Any

import psycopg
import typer
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from de_core.config import LoadedConfig, load_config
from de_core.config.loader import parse_config
from de_core.engine import InjectedFailure, pipeline_lock, run_pipeline
from de_core.engine.backfill import create_backfill, mark_running, record_interval
from de_core.inspect.settings import default_repo_root
from de_core.state import migrate
from de_core.validate.run import reprocess

log = logging.getLogger(__name__)

PID = "e1_p1_core_banking"
P1_PIPELINE = Path("specs") / "E1-uae-bank" / "P1-core-banking-batch" / "pipeline.yaml"
REPLAY_FIXTURES = Path("tests") / "e1" / "replay" / "fixtures"
FDIC_FIXTURES = Path("tests") / "e1" / "p2" / "fixtures"
#: Synthetic transactions added to one replay day: enough rows that two bad ones stay under
#: the 1% quarantine threshold (code 1, not 3), and far above the usual daily volume.
BIG_BATCH = 250
FIRST_SYNTHETIC_ID = 900_000


class DemoError(RuntimeError):
    """The target database is not empty, or the fixtures are missing."""


@dataclass
class DemoSummary:
    dsn: str
    p1_runs: list[int] = field(default_factory=list)
    failed_run: int | None = None
    resumed_run: int | None = None
    skipped_run: int | None = None
    quarantine_run: int | None = None
    backfill_run: int | None = None
    rebuild_run: int | None = None
    p2_runs: list[int] = field(default_factory=list)
    backfills: list[int] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)


# --- database helpers -------------------------------------------------------------------------


def create_database(dsn: str) -> bool:
    """Create the DSN's database if it does not exist (connects to ``postgres``)."""
    params = conninfo_to_dict(dsn)
    name = params.get("dbname")
    if not name:
        raise DemoError("the DSN names no database")
    admin = make_conninfo(dsn, dbname="postgres")
    with psycopg.connect(admin, autocommit=True) as conn:
        exists = conn.execute("SELECT 1 FROM pg_database WHERE datname = %s", (name,)).fetchone()
        if exists:
            return False
        conn.execute(
            sql.SQL("CREATE DATABASE {} ENCODING 'UTF8' TEMPLATE template0").format(
                sql.Identifier(str(name))
            )
        )
    return True


def _require_empty(dsn: str) -> None:
    with psycopg.connect(dsn, autocommit=True) as conn:
        row = conn.execute("SELECT to_regclass('ctl.run') IS NOT NULL").fetchone()
        if row and row[0]:
            raise DemoError("the database already has a ctl schema: build the demo on an empty one")


def _db_now(dsn: str) -> datetime:
    with psycopg.connect(dsn, autocommit=True) as conn:
        row = conn.execute("SELECT clock_timestamp()").fetchone()
    assert row is not None
    value: datetime = row[0]
    return value


def _tables(conn: psycopg.Connection[Any], schema: str, column: str) -> list[str]:
    rows = conn.execute(
        "SELECT c.table_schema || '.' || c.table_name FROM information_schema.columns c"
        " JOIN information_schema.tables t USING (table_schema, table_name)"
        " WHERE c.table_schema = %s AND c.column_name = %s AND t.table_type = 'BASE TABLE'",
        (schema, column),
    ).fetchall()
    return [str(r[0]) for r in rows]


def _ident(name: str) -> sql.Composed:
    return sql.SQL(".").join(sql.Identifier(p) for p in name.split("."))


def backdate(dsn: str, since: datetime, days: float) -> None:
    """Move every row written at or after ``since`` back by ``days`` (see module docstring)."""
    if days <= 0:
        return
    shift = timedelta(days=days)
    ctl_cols = (
        ("ctl.run", ("started_at", "ended_at")),
        ("ctl.step_log", ("started_at", "ended_at")),
        ("ctl.reconciliation", ("checked_at",)),
        ("ctl.observation", ("observed_at",)),
        ("ctl.watermark", ("updated_at",)),
        ("ctl.backfill", ("requested_at", "started_at", "finished_at")),
        ("ctl.backfill_interval", ("started_at", "finished_at")),
    )
    with psycopg.connect(dsn, autocommit=True) as conn, conn.transaction():
        targets: list[tuple[str, tuple[str, ...]]] = list(ctl_cols)
        # Bronze is append-only (a trigger refuses UPDATE). Only a superuser may bypass the
        # trigger for this transaction; otherwise bronze keeps its real ingest times.
        try:
            with conn.transaction():
                conn.execute("SET LOCAL session_replication_role = replica")
            targets += [(t, ("_ingested_at",)) for t in _tables(conn, "bronze", "_ingested_at")]
        except psycopg.errors.InsufficientPrivilege:
            log.warning("not a superuser: bronze _ingested_at keeps its real time")
        for schema in ("silver", "quarantine"):
            targets += [(t, ("_ingested_at",)) for t in _tables(conn, schema, "_ingested_at")]
        targets += [(t, ("quarantined_at",)) for t in _tables(conn, "quarantine", "quarantined_at")]
        for table, cols in targets:
            exists = conn.execute("SELECT to_regclass(%s) IS NOT NULL", (table,)).fetchone()
            if not exists or not exists[0]:
                continue
            for col in cols:
                conn.execute(
                    sql.SQL("UPDATE {t} SET {c} = {c} - %s WHERE {c} >= %s").format(
                        t=_ident(table), c=sql.Identifier(col)
                    ),
                    (shift, since),
                )


# --- the scenario -----------------------------------------------------------------------------


def _src(dsn: str, statement: Any, params: Any = None) -> None:
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(statement, params)


def _replay_date(dsn: str) -> date:
    with psycopg.connect(dsn, autocommit=True) as conn:
        row = conn.execute("SELECT replay_date FROM src.replay_clock WHERE id = 1").fetchone()
    assert row is not None
    value: date = row[0]
    return value


def _add_big_batch(dsn: str) -> None:
    """``BIG_BATCH`` small deposits on the replay day, one negative amount (T02) and one
    unknown type (T03): 2 of 252 rows quarantined, under the 1% threshold.

    Each synthetic row carries its account's current balance, so the gold balance snapshot
    still reconciles with ``silver.account`` (the running-balance check T06 only warns).
    """
    day = _replay_date(dsn)
    with psycopg.connect(dsn, autocommit=True) as conn:
        balances: dict[int, Any] = dict(
            conn.execute("SELECT account_id, current_balance FROM src.account").fetchall()
        )
    accounts = sorted(balances)
    rows = []
    for i in range(BIG_BATCH):
        acc = accounts[i % len(accounts)]
        rows.append(
            (FIRST_SYNTHETIC_ID + i, acc, day, "PRIJEM", "VKLAD", 10 + i % 40, balances[acc])
        )
    acc = accounts[0]
    rows.append((FIRST_SYNTHETIC_ID + BIG_BATCH, acc, day, "PRIJEM", "VKLAD", -25, balances[acc]))
    rows.append((FIRST_SYNTHETIC_ID + BIG_BATCH + 1, acc, day, "XFER", "VKLAD", 40, balances[acc]))
    with psycopg.connect(dsn, autocommit=True) as conn, conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO src.transaction (trans_id, account_id, trans_date, type, operation,"
            " amount, balance) VALUES (%s, %s, %s, %s, %s, %s, %s)",
            rows,
        )


def _step(dsn: str, days_ago: float, action: Callable[[], Any]) -> Any:
    """Run ``action``, then move what it wrote ``days_ago`` days back."""
    since = _db_now(dsn)
    try:
        return action()
    finally:
        backdate(dsn, since, days_ago)


def _engine(summary: DemoSummary, loaded: LoadedConfig, dsn: str, **kw: Any) -> int | None:
    result = run_pipeline(loaded, dsn=dsn, **kw)
    if result.run_id is not None and result.run_id not in summary.p1_runs:
        summary.p1_runs.append(result.run_id)
    return result.run_id


def _last_run(dsn: str, pipeline_id: str) -> int:
    with psycopg.connect(dsn, autocommit=True) as conn:
        row = conn.execute(
            "SELECT max(run_id) FROM ctl.run WHERE pipeline_id = %s", (pipeline_id,)
        ).fetchone()
    assert row is not None and row[0] is not None
    return int(row[0])


def _p1(summary: DemoSummary, dsn: str, root: Path, work: Path) -> None:
    import e1.p1.engine_steps  # noqa: F401  (registers the P1 gold step)
    from e1.p1.ecb_synth import write_synthetic_ecb
    from e1.p1.gold_dims import load_fx
    from e1.replay import engine as replay

    fixtures = root / REPLAY_FIXTURES
    if not fixtures.is_dir():
        raise DemoError(f"replay fixtures not found in {fixtures}")
    loaded = load_config(root / P1_PIPELINE, env={"E1BANK_DSN": dsn})
    # From the big batch on, the runs use an edited config (new description, so a new
    # config_hash): the pipeline page shows two config versions and one run with
    # config_changed.
    text = (root / P1_PIPELINE).read_text(encoding="utf-8")
    edited = text.replace(
        f"description: {loaded.config.pipeline.description}",
        f"description: {loaded.config.pipeline.description} (demo edit)",
    )
    loaded_v2 = parse_config(edited, env={"E1BANK_DSN": dsn}, path=root / P1_PIPELINE)
    if loaded_v2.config_hash == loaded.config_hash:
        summary.notes.append("config edit did not change the hash")

    def first_day() -> None:
        replay.init(dsn, fixtures)
        replay.advance(dsn, 3)
        ecb = write_synthetic_ecb(work / "ecb.csv", date(2020, 12, 1), date(2022, 12, 31))
        load_fx(loaded, dsn=dsn, start=date(2021, 1, 1), end=date(2022, 12, 31), csv_path=ecb)
        _engine(summary, loaded, dsn)

    _step(dsn, 6.2, first_day)

    def second_day() -> None:
        replay.advance(dsn, 5)
        _engine(summary, loaded, dsn)

    _step(dsn, 5.1, second_day)

    def failed_extract() -> None:
        replay.advance(dsn, 7)
        with contextlib.suppress(InjectedFailure):
            run_pipeline(loaded, dsn=dsn, fail_at="extract")
        summary.failed_run = _last_run(dsn, PID)
        summary.p1_runs.append(summary.failed_run)

    _step(dsn, 4.3, failed_extract)

    def failed_gold() -> None:
        _src(
            dsn,
            "UPDATE src.transaction SET amount = amount + 1, updated_at = now()"
            " WHERE trans_id = 105",
        )
        with contextlib.suppress(InjectedFailure):
            run_pipeline(loaded, dsn=dsn, fail_at="gold")
        summary.resumed_run = _last_run(dsn, PID)
        summary.p1_runs.append(summary.resumed_run)

    _step(dsn, 3.4, failed_gold)

    def resumed_and_skipped() -> None:
        run_id = _engine(summary, loaded, dsn)  # resumes the gold failure (attempt 2)
        if run_id != summary.resumed_run:
            summary.notes.append(f"expected run {summary.resumed_run} to resume, got {run_id}")
        with pipeline_lock(dsn, PID):
            summary.skipped_run = _engine(summary, loaded, dsn)

    _step(dsn, 2.5, resumed_and_skipped)

    def big_batch() -> None:
        replay.advance(dsn, 10)
        _add_big_batch(dsn)
        summary.quarantine_run = _engine(summary, loaded_v2, dsn)
        reprocess(loaded_v2, dsn=dsn, entity="transaction", rule="T03", discard=True)

    _step(dsn, 1.6, big_batch)

    def backfill_and_rebuild() -> None:
        start = datetime.now(UTC) - timedelta(days=3650)
        summary.backfill_run = _engine(summary, loaded_v2, dsn, backfill_from=start)
        summary.rebuild_run = _engine(summary, loaded_v2, dsn, rebuild_layer="gold")

    _step(dsn, 1.2, backfill_and_rebuild)

    def last_day() -> None:
        replay.advance(dsn, 120)
        _engine(summary, loaded_v2, dsn)

    _step(dsn, 0.05, last_day)


def _backfills(summary: DemoSummary, dsn: str) -> None:
    def partial() -> None:
        with psycopg.connect(dsn, autocommit=True) as conn:
            bid = create_backfill(
                conn,
                dag_id="e1_berka_daily",
                from_date=date(2026, 11, 1),
                to_date=date(2026, 11, 6),
                requested_by="demo",
                notes="demo: replay a week of Berka days",
            )
            starts = [
                r[0]
                for r in conn.execute(
                    "SELECT interval_start FROM ctl.backfill_interval WHERE backfill_id = %s"
                    " ORDER BY interval_start",
                    (bid,),
                ).fetchall()
            ]
            outcomes: list[tuple[int | None, str | None]] = [
                (0, None),
                (1, None),
                (2, None),
                (0, None),
                (None, "InjectedFailure: injected failure at extract"),
                (0, None),
            ]
            for start, (code, error) in zip(starts, outcomes, strict=True):
                mark_running(conn, bid, start)
                record_interval(conn, bid, start, return_code=code, error=error)
        summary.backfills.append(bid)

    _step(dsn, 2.0, partial)

    def running() -> None:
        with psycopg.connect(dsn, autocommit=True) as conn:
            bid = create_backfill(
                conn,
                dag_id="e1_fdic_weekly",
                from_date=date(2026, 12, 1),
                to_date=date(2026, 12, 3),
                requested_by="demo",
            )
            first = conn.execute(
                "SELECT min(interval_start) FROM ctl.backfill_interval WHERE backfill_id = %s",
                (bid,),
            ).fetchone()
            assert first is not None
            record_interval(conn, bid, first[0], return_code=0)
            second = conn.execute(
                "SELECT min(interval_start) FROM ctl.backfill_interval WHERE backfill_id = %s"
                " AND status = 'pending'",
                (bid,),
            ).fetchone()
            assert second is not None
            mark_running(conn, bid, second[0])
        summary.backfills.append(bid)

    _step(dsn, 0.3, running)


def _p2(summary: DemoSummary, dsn: str, root: Path) -> None:
    from e1.p2 import fdic
    from e1.p2.fdic_replay import FdicReplay

    fixtures = root / FDIC_FIXTURES
    if not fixtures.is_dir():
        summary.notes.append(f"P2 skipped: FDIC fixtures not found in {fixtures}")
        return

    def transport() -> Any:
        return FdicReplay(fixtures_dir=fixtures).transport

    def institutions() -> None:
        fdic.refresh("institutions", dsn=dsn, transport=transport())
        summary.p2_runs.append(_last_run(dsn, "e1_p2_fdic"))

    _step(dsn, 3.0, institutions)

    def financials() -> None:
        fdic.load_financials(
            quarter="2024-03-31", dsn=dsn, transport=transport(), today="2024-08-01"
        )
        summary.p2_runs.append(_last_run(dsn, "e1_p2_fdic"))
        fdic.build_gold(dsn=dsn)
        summary.p2_runs.append(_last_run(dsn, "e1_p2_fdic"))

    _step(dsn, 0.2, financials)


def build_demo(dsn: str, *, repo_root: Path | None = None, p2: bool = True) -> DemoSummary:
    """Migrate an empty database and fill it with the demo scenario; returns what was built."""
    root = repo_root or default_repo_root()
    _require_empty(dsn)
    migrate.upgrade(dsn)
    summary = DemoSummary(dsn)
    with tempfile.TemporaryDirectory(prefix="inspect-demo-") as work:
        _p1(summary, dsn, root, Path(work))
    _backfills(summary, dsn)
    if p2:
        _p2(summary, dsn, root)
    else:
        summary.notes.append("P2 skipped (p2=False)")
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("ANALYZE")
    return summary


# --- CLI --------------------------------------------------------------------------------------

cli = typer.Typer(help="Build the inspector demo database", no_args_is_help=True)


@cli.command("demo")
def demo_command(
    dsn: Annotated[str, typer.Option(help="target database (must be empty)")],
    create: Annotated[bool, typer.Option(help="create the database if missing")] = False,
    p2: Annotated[bool, typer.Option(help="also run the P2 FDIC pipeline offline")] = True,
    repo_root: Annotated[
        Path | None, typer.Option(help="repo with specs/ and tests/ fixtures")
    ] = None,
) -> None:
    """Build the demo database on DSN by running the real engine over the fixture bank."""
    logging.basicConfig(level=logging.WARNING)
    if create and create_database(dsn):
        typer.echo("database created")
    try:
        s = build_demo(dsn, repo_root=repo_root, p2=p2)
    except DemoError as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(4) from exc
    typer.echo(f"P1 runs {s.p1_runs}; failed {s.failed_run}; resumed {s.resumed_run};")
    typer.echo(f"skipped {s.skipped_run}; quarantine {s.quarantine_run};")
    typer.echo(f"backfill {s.backfill_run}; rebuild {s.rebuild_run}")
    typer.echo(f"P2 runs {s.p2_runs}; backfills {s.backfills}")
    for note in s.notes:
        typer.echo(f"note: {note}")


@cli.callback()
def _main() -> None:
    """Inspector tools."""


if __name__ == "__main__":  # pragma: no cover
    cli()
