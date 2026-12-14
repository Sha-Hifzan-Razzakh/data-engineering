"""Exit statuses of the ``engine`` CLI (known issues E1-E6, E8) and the run status mapping (D6).

Return codes 0-4 are exit statuses; a usage error exits 64; a config error or any other
uncaught error prints one line and exits 4 (``DE_DEBUG=1`` adds the traceback).
"""

from __future__ import annotations

import logging
from collections.abc import Iterator
from pathlib import Path

import psycopg
import pytest
from psycopg import sql
from typer.testing import CliRunner

from de_core.cli import app
from de_core.errors import (
    EX_USAGE,
    CommandUsageError,
    ConfigError,
    LockNotAcquiredError,
    QualityThresholdError,
    ReturnCode,
    exit_code_for,
    run_status,
)
from de_core.state import migrate

REPO = Path(__file__).resolve().parents[2]
P1_PIPELINE = REPO / "specs" / "E1-uae-bank" / "P1-core-banking-batch" / "pipeline.yaml"
CFPB_PIPELINE = REPO / "specs" / "E1-uae-bank" / "P2-orchestration" / "cfpb" / "pipeline.yaml"
UNREACHABLE = "postgresql://nobody@127.0.0.1:1/none"


@pytest.fixture
def bad_config(tmp_path: Path) -> Path:
    path = tmp_path / "pipeline.yaml"
    path.write_text("pipeline:\n  id: broken\nentities: 3\n")
    return path


# --- D6: one mapping from return code to ctl.run.status ------------------------------------


@pytest.mark.parametrize(
    ("code", "status"),
    [(0, "succeeded"), (1, "succeeded"), (2, "skipped"), (3, "failed"), (4, "failed")],
)
def test_run_status_mapping(code: int, status: str) -> None:
    assert run_status(code) == status
    assert run_status(ReturnCode(code)) == status


def test_exit_code_for_errors() -> None:
    assert exit_code_for(CommandUsageError("no")) == EX_USAGE == 64
    assert exit_code_for(ConfigError("bad")) == 4
    assert exit_code_for(LockNotAcquiredError("held")) == 2
    assert exit_code_for(QualityThresholdError("3%")) == 3
    assert exit_code_for(RuntimeError("boom")) == 4


# --- E1: usage errors exit 64, never 2 -----------------------------------------------------


@pytest.mark.parametrize(
    "args",
    [
        ["run", str(P1_PIPELINE)],  # no DSN
        ["validate", "-p", str(P1_PIPELINE)],
        ["silver", "-p", str(P1_PIPELINE)],
        ["extract", str(P1_PIPELINE)],
        ["pipeline", "gold", str(CFPB_PIPELINE)],
        ["db", "upgrade"],
        ["run", str(P1_PIPELINE), "--target-dsn", UNREACHABLE, "--rebuild-layer", "bronze"],
        ["run", str(P1_PIPELINE), "--target-dsn", UNREACHABLE, "--from", "yesterday"],
        ["run", "--no-such-option"],
        ["no-such-command"],
        ["gold", "dims", "-p", str(P1_PIPELINE), "--target-dsn", UNREACHABLE, "--as-of", "x"],
    ],
)
def test_usage_errors_exit_64(args: list[str], monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("E1BANK_DSN", raising=False)
    out = CliRunner().invoke(app, args)
    assert out.exit_code == EX_USAGE, out.output


# --- E3 / E5: one line and exit 4 instead of a traceback (or exit 1) -----------------------


def test_invalid_config_exits_4(bad_config: Path) -> None:
    out = CliRunner().invoke(app, ["config", "validate", str(bad_config)])
    assert out.exit_code == 4, out.output
    assert "invalid pipeline config" in out.output


def test_drift_check_with_an_invalid_config_prints_a_message(bad_config: Path) -> None:
    out = CliRunner().invoke(app, ["drift-check", "-p", str(bad_config)])
    assert out.exit_code == 4, out.output
    assert "drift-check failed" in out.output
    assert isinstance(out.exception, SystemExit)  # handled, no traceback


@pytest.mark.parametrize(
    "args",
    [
        ["config", "apply", str(CFPB_PIPELINE), "--dsn", UNREACHABLE],
        ["pipeline", "entity", str(CFPB_PIPELINE), "complaint", "--dsn", UNREACHABLE],
        ["pipeline", "gold", str(CFPB_PIPELINE), "--dsn", UNREACHABLE],
        ["reprocess", "-p", str(P1_PIPELINE), "-e", "transaction", "--target-dsn", UNREACHABLE],
        ["db", "upgrade", "--dsn", UNREACHABLE],
    ],
)
def test_uncaught_errors_print_one_line_and_exit_4(
    args: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("DE_DEBUG", raising=False)
    monkeypatch.setenv("E1BANK_DSN", UNREACHABLE)
    out = CliRunner().invoke(app, args)
    assert out.exit_code == 4, out.output
    assert isinstance(out.exception, SystemExit)  # handled, not an uncaught traceback
    lines = [line for line in out.stderr.splitlines() if line.strip()]
    assert len(lines) == 1, out.stderr
    assert "Traceback" not in out.output


def test_de_debug_prints_the_traceback(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DE_DEBUG", "1")
    out = CliRunner().invoke(app, ["config", "apply", str(CFPB_PIPELINE), "--dsn", UNREACHABLE])
    assert out.exit_code == 4, out.output
    assert "Traceback" in out.stderr


# --- on a database -------------------------------------------------------------------------


@pytest.fixture
def migrated(pg_dsn: str) -> str:
    migrate.upgrade(pg_dsn)
    return pg_dsn


@pytest.mark.db
def test_pipeline_gold_before_config_apply_says_what_to_run(migrated: str) -> None:
    """E5: was ForeignKeyViolation on ctl.run.pipeline_id."""
    out = CliRunner().invoke(app, ["pipeline", "gold", str(CFPB_PIPELINE), "--dsn", migrated])
    assert out.exit_code == 4, out.output
    assert "not registered in ctl.pipeline" in out.output and "engine config apply" in out.output
    assert "ForeignKeyViolation" not in out.output
    with psycopg.connect(migrated) as conn:
        assert conn.execute("SELECT count(*) FROM ctl.run").fetchone() == (0,)


@pytest.mark.db
def test_match_review_before_the_first_match_run(migrated: str) -> None:
    """E5: was UndefinedTable ctl.match_review."""
    pytest.importorskip("rapidfuzz")
    runner = CliRunner()
    out = runner.invoke(app, ["match", "review", "list", "--dsn", migrated])
    assert out.exit_code == 0, out.output
    assert "no review queue yet" in out.output
    out = runner.invoke(
        app, ["match", "review", "accept", "1", "--by", "me", "--reason", "x", "--dsn", migrated]
    )
    assert out.exit_code == EX_USAGE, out.output
    assert "refused: no review queue yet" in out.output


@pytest.mark.db
def test_match_run_error_closes_the_run_with_4(
    migrated: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """E3: an unexpected error in match run is recorded as 4 and exits 4 (was exit 1)."""
    pytest.importorskip("rapidfuzz")
    from e1.p5 import match

    def broken(*_: object, **__: object) -> None:
        raise RuntimeError("names table unreadable")

    monkeypatch.setattr(match, "load_source_names", broken)
    out = CliRunner().invoke(app, ["match", "run", "--dsn", migrated])
    assert out.exit_code == 4, out.output
    assert "RuntimeError: names table unreadable" in out.output
    with psycopg.connect(migrated) as conn:
        run = conn.execute(
            "SELECT status, return_code FROM ctl.run ORDER BY run_id DESC LIMIT 1"
        ).fetchone()
        step = conn.execute(
            "SELECT step, status FROM ctl.step_log ORDER BY run_id DESC, step_no DESC LIMIT 1"
        ).fetchone()
    assert run == ("failed", 4)
    assert step == ("error", "failed")


@pytest.fixture
def restore_logging() -> Iterator[None]:
    root, alembic = logging.getLogger(), logging.getLogger("alembic")
    handlers, level, alembic_level = root.handlers[:], root.level, alembic.level
    yield
    for h in root.handlers[:]:
        if h not in handlers:
            root.removeHandler(h)
    for h in handlers:
        if h not in root.handlers:
            root.addHandler(h)
    root.setLevel(level)
    alembic.setLevel(alembic_level)


@pytest.mark.db
@pytest.mark.usefixtures("restore_logging")
def test_db_upgrade_logs_each_revision(pg_dsn: str) -> None:
    """E6: alembic.ini's logging config is applied for ``engine db upgrade``."""
    out = CliRunner().invoke(app, ["db", "upgrade", "--dsn", pg_dsn])
    assert out.exit_code == 0, out.output
    assert "Running upgrade  -> 0001" in out.output
    assert "Running upgrade 0003 -> 0004" in out.output


@pytest.mark.db
def test_temp_cluster_is_utf8(pg_dsn: str) -> None:
    """E8: tests/conftest.py creates its cluster with -E UTF8 whatever the locale."""
    with psycopg.connect(pg_dsn) as conn:
        assert conn.execute("SHOW server_encoding").fetchone() == ("UTF8",)


@pytest.fixture
def sql_ascii_dsn(pg_server_dsn: str) -> Iterator[str]:
    name = "t_sql_ascii_e8"
    with psycopg.connect(pg_server_dsn, autocommit=True) as conn:
        conn.execute(sql.SQL("DROP DATABASE IF EXISTS {}").format(sql.Identifier(name)))
        conn.execute(
            sql.SQL(
                "CREATE DATABASE {} ENCODING 'SQL_ASCII' TEMPLATE template0"
                " LC_COLLATE 'C' LC_CTYPE 'C'"
            ).format(sql.Identifier(name))
        )
    base, _, _ = pg_server_dsn.rpartition("/")
    try:
        yield f"{base}/{name}"
    finally:
        with psycopg.connect(pg_server_dsn, autocommit=True) as conn:
            conn.execute(
                sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name))
            )


@pytest.mark.db
@pytest.mark.usefixtures("restore_logging")
def test_upgrade_on_sql_ascii_explains_the_fix(sql_ascii_dsn: str) -> None:
    """E8: was ``TypeError: cannot use a string pattern on a bytes-like object``."""
    with pytest.raises(RuntimeError, match="uses encoding SQL_ASCII; the warehouse needs UTF8"):
        migrate.upgrade(sql_ascii_dsn)
    out = CliRunner().invoke(app, ["db", "upgrade", "--dsn", sql_ascii_dsn])
    assert out.exit_code == 4, out.output
    assert "createdb -E UTF8" in out.output and "TypeError" not in out.output
