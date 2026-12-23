"""Known issue A6: the writer role's grants, one source for the CLI, compose and the manual."""

from __future__ import annotations

import re
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from typer.testing import CliRunner

from de_assist.analytics import marts
from de_assist.analytics.runner import run_recipe
from de_assist.cli import app
from de_assist.db.grants import GrantError, apply_writer_grants, render, writer_grants
from de_core.state.migrate import upgrade
from tests.assist.analytics.fakes import FakeQueryRunner
from tests.assist.analytics.test_marts_db import _runs

REPO = Path(__file__).resolve().parents[3]
MANUAL = REPO / "docs" / "guide" / "operations-manual.md"
PASSWORD = "pw-" + uuid.uuid4().hex[:10]


# --------------------------------------------------------------------------- the SQL text
def test_the_manual_shows_the_sql_the_cli_runs() -> None:
    # The block in 19.1 is the generated text for the local names, byte for byte.
    text = MANUAL.read_text()
    section = text[text.index("### 19.1") : text.index("### 19.2")]
    block = "```sql\n" + render("assist_writer", database="e1bank", owner="e1bank") + "```"
    assert block in section


def test_grants_cover_the_two_schemas_and_nothing_else() -> None:
    stmts = writer_grants("w", database="d", owner="o")
    assert all("assist, analytics" in s for s in stmts[1:])
    assert not any(re.search(r"\b(gold|silver|bronze|ctl|quarantine|gov)\b", s) for s in stmts)
    assert any("ON ALL SEQUENCES" in s for s in stmts)
    assert sum("ALTER DEFAULT PRIVILEGES FOR ROLE o" in s for s in stmts) == 2


@pytest.mark.parametrize("bad", ["Writer", "w-1", "w;drop", "1w", ""])
def test_names_must_be_plain_identifiers(bad: str) -> None:
    with pytest.raises(GrantError):
        writer_grants(bad, database="d", owner="o")


def test_cli_prints_the_sql_for_the_dsn_without_connecting() -> None:
    env = {"E1BANK_DSN": "postgresql://owner_x:secret@db.invalid:5432/bank_x"}
    result = CliRunner().invoke(app, ["db", "grant-writer", "--role", "w_x"], env=env)
    assert result.exit_code == 0, result.output
    assert result.stdout == render("w_x", database="bank_x", owner="owner_x")
    assert "secret" not in result.output
    named = CliRunner().invoke(
        app,
        ["db", "grant-writer", "--role", "w_x", "--password-env", "MY_PW"],
        env={**env, "MY_PW": "hunter2"},
    )
    assert named.exit_code == 0 and "$MY_PW" in named.stdout and "hunter2" not in named.output
    assert CliRunner().invoke(app, ["db", "grant-writer", "--role", "W"]).exit_code == 64


# --------------------------------------------------------------------------- on a database
@pytest.fixture
def owner_dsn(pg_dsn: str) -> str:
    upgrade(pg_dsn)
    return pg_dsn


@pytest.fixture
def role(owner_dsn: str) -> Iterator[str]:
    name = f"assist_w_{uuid.uuid4().hex[:8]}"
    yield name
    with psycopg.connect(owner_dsn, autocommit=True) as conn:
        if conn.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (name,)).fetchone():
            conn.execute(sql.SQL("DROP OWNED BY {}").format(sql.Identifier(name)))
            conn.execute(sql.SQL("DROP ROLE {}").format(sql.Identifier(name)))


def _as(dsn: str, role: str) -> str:
    info = conninfo_to_dict(dsn)
    info.update(user=role, password=PASSWORD)
    return make_conninfo(**info)


@pytest.mark.db
def test_the_role_writes_assist_and_analytics_but_not_gold_or_ctl(
    owner_dsn: str, role: str
) -> None:
    with psycopg.connect(owner_dsn) as conn:
        with pytest.raises(GrantError, match="does not exist"):
            apply_writer_grants(conn, role)
        done = apply_writer_grants(conn, role, password=PASSWORD)
        again = apply_writer_grants(conn, role)  # idempotent; keeps the password
    assert done.created and done.password_set and not again.created
    writer = _as(owner_dsn, role)

    # what Assist does: a recipe run (insert, update), its mart rows, then pruning (delete)
    fake = FakeQueryRunner({"run_list": _runs()})
    old = datetime.now(UTC) - timedelta(days=200)
    first = run_recipe(
        "run_reliability_daily",
        {},
        query_runner=fake,
        write_dsn=writer,
        triggered_by="cli",
        now=old,
    )
    run_recipe(
        "run_reliability_daily",
        {},
        query_runner=fake,
        write_dsn=writer,
        triggered_by="cli",
        reuse=False,
    )
    reused = run_recipe(
        "run_reliability_daily", {}, query_runner=fake, write_dsn=writer, triggered_by="cli"
    )
    assert reused.reused
    with psycopg.connect(owner_dsn) as conn:
        stamped = marts.get_run(conn, reused.recipe_run_id)
    assert stamped is not None and stamped["reuse_count"] == 1  # the writer may stamp it
    with psycopg.connect(writer) as conn:
        conn.execute("INSERT INTO assist.conversation (title) VALUES ('t')")
        report = marts.prune_runs(
            conn, older_than=timedelta(days=90), now=datetime.now(UTC), execute=True
        )
        assert report.recipe_run_ids == (first.recipe_run_id,)

    # and nothing else: the warehouse schemas are closed to it
    for stmt in (
        "SELECT count(*) FROM ctl.run",
        "INSERT INTO ctl.pipeline (pipeline_id) VALUES ('x')",
        "SELECT count(*) FROM gold.dim_date",
        "CREATE TABLE gold.x (a int)",
    ):
        with psycopg.connect(writer) as conn, pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute(stmt.encode())

    # default privileges: a mart a later migration adds is writable without granting again
    with psycopg.connect(owner_dsn) as conn:
        conn.execute("CREATE TABLE analytics.later_mart (a int)")
    with psycopg.connect(writer) as conn:
        conn.execute("INSERT INTO analytics.later_mart VALUES (1)")
        conn.execute("DELETE FROM analytics.later_mart")


@pytest.mark.db
def test_cli_execute_creates_the_role_with_the_password_from_the_env(
    owner_dsn: str, role: str
) -> None:
    runner = CliRunner()
    args = ["db", "grant-writer", "--role", role, "--execute"]
    missing = runner.invoke(app, args, env={"E1BANK_DSN": owner_dsn})
    assert missing.exit_code == 64 and "does not exist" in missing.output
    unset = runner.invoke(app, [*args, "--password-env", "A09_PW"], env={"E1BANK_DSN": owner_dsn})
    assert unset.exit_code == 64 and "A09_PW" in unset.output

    env = {"E1BANK_DSN": owner_dsn, "A09_PW": PASSWORD}
    result = runner.invoke(app, [*args, "--password-env", "A09_PW"], env=env)
    assert result.exit_code == 0, result.output
    assert f"role {role}: created, password set" in result.stdout
    assert PASSWORD not in result.output
    with psycopg.connect(_as(owner_dsn, role)) as conn:
        conn.execute("INSERT INTO assist.conversation (title) VALUES ('t')")
