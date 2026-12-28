"""Runs inside a subprocess with the code of one tree (the base revision or the change).

``python -P _inside.py <tree> <report.json> <command> <dsn> [args]``. Not imported by anything:
the checker process holds the checker's own code, and the two trees may disagree about de_core.
"""

from __future__ import annotations

import json
import logging
import sys
from pathlib import Path
from typing import Any

P1_PIPELINE = Path("specs/E1-uae-bank/P1-core-banking-batch/pipeline.yaml")
SEGMENTS_SQL = Path("sql/gold/agg_customer_segment.sql")
SEGMENTS_VIEW = "gold.agg_customer_segment"
TOUCHED_ROWS = 3


def build(tree: Path, dsn: str) -> None:
    """The demo database plus the segment view, which the demo itself does not create."""
    import psycopg

    from de_core.inspect.demo import build_demo

    build_demo(dsn, repo_root=tree)
    view_sql = tree / SEGMENTS_SQL
    if view_sql.exists():
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(view_sql.read_text(encoding="utf-8").encode())


def migrate(dsn: str, direction: str, revision: str) -> list[str]:
    """Upgrade or downgrade; returns every statement that ran, Alembic's own included."""
    from sqlalchemy import event
    from sqlalchemy.engine import Engine

    from de_core.state import migrate as runner

    statements: list[str] = []

    @event.listens_for(Engine, "before_cursor_execute")
    def _record(_c: Any, _cur: Any, statement: str, *_rest: Any) -> None:
        statements.append(statement)

    getattr(runner, direction)(dsn, revision)
    return statements


def exercise(tree: Path, dsn: str) -> dict[str, int]:
    """Run P1 incrementally over a few touched source rows, then rebuild gold; return codes.

    The rebuild matters: an incremental run reads only touched rows, so SQL that is wrong for
    the rest, or a new column nobody backfilled, would not show.
    """
    import psycopg
    from psycopg import sql

    import e1.p1.engine_steps  # noqa: F401  (registers the P1 gold step)
    from de_core.config import load_config
    from de_core.engine import run_pipeline

    loaded = load_config(tree / P1_PIPELINE, env={"E1BANK_DSN": dsn})
    with psycopg.connect(dsn, autocommit=True) as conn:
        for entity in loaded.config.resolved_entities():
            table = sql.Identifier("src", entity.entity.source_table)
            conn.execute(
                sql.SQL(
                    "UPDATE {t} SET updated_at = now() WHERE ctid IN"
                    " (SELECT ctid FROM {t} ORDER BY 1 LIMIT {n})"
                ).format(t=table, n=sql.Literal(TOUCHED_ROWS))
            )
    codes = {
        "incremental run": int(run_pipeline(loaded, dsn=dsn).return_code),
        "gold rebuild": int(run_pipeline(loaded, dsn=dsn, rebuild_layer="gold").return_code),
    }
    with psycopg.connect(dsn, autocommit=True) as conn:
        row = conn.execute("SELECT to_regclass(%s) IS NOT NULL", (SEGMENTS_VIEW,)).fetchone()
        if row and row[0]:
            conn.execute(f"REFRESH MATERIALIZED VIEW {SEGMENTS_VIEW}".encode())
    return codes


def heads(tree: Path) -> dict[str, list[str]]:
    """The Alembic heads and every revision id of the tree."""
    from alembic.config import Config
    from alembic.script import ScriptDirectory

    cfg = Config()
    cfg.set_main_option("script_location", str(tree / "migrations"))
    script = ScriptDirectory.from_config(cfg)
    return {
        "heads": sorted(script.get_heads()),
        "revisions": [r.revision for r in script.walk_revisions()],
    }


def main(argv: list[str]) -> None:
    logging.basicConfig(level=logging.ERROR)
    tree, out, command, dsn, *args = argv
    root = Path(tree).resolve()

    import de_core

    if not Path(str(de_core.__file__)).resolve().is_relative_to(root):
        raise SystemExit(f"imported de_core from {de_core.__file__}, not from {root}")
    report: Any = None
    if command == "build":
        build(root, dsn)
    elif command in ("upgrade", "downgrade"):
        report = migrate(dsn, command, args[0])
    elif command == "exercise":
        report = exercise(root, dsn)
    elif command == "heads":
        report = heads(root)
    else:
        raise SystemExit(f"unknown command {command!r}")
    Path(out).write_text(json.dumps(report), encoding="utf-8")


if __name__ == "__main__":
    main(sys.argv[1:])
