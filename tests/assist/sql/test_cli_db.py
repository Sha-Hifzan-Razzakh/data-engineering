"""``de-assist sql ...`` and ``ask --sql/--no-sql`` (SPEC 16.7), offline profile, demo database.

Offline the SQL model is the scripted fake over ``OFFLINE_SCRIPT``; ``sql eval --canned`` uses
the golden file's canned queries.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner, Result

from de_assist.cli import app
from de_core.inspect.demo import DemoSummary

pytestmark = pytest.mark.db

REPO = Path(__file__).resolve().parents[3]
ODD = "How many entities does each pipeline load, by load type?"


@pytest.fixture
def cli(demo_db: DemoSummary) -> Any:
    def invoke(*args: str, **env: str | None) -> Result:
        base: dict[str, str | None] = {
            "ASSIST_PROFILE": "offline",
            "ASSIST_CONFIG": str(REPO / "configs" / "assist.yaml"),
            "INSPECT_DSN": demo_db.dsn,
            "ASSIST_DSN": demo_db.dsn,
            "INSPECT_SHOW_PII": None,
            "ASSIST_FREE_SQL": "true",
        }
        return CliRunner().invoke(app, list(args), env={**base, **env})

    return invoke


def test_every_sql_command_says_when_it_is_off(cli: Any) -> None:
    for args in (
        ("sql", "schema"),
        ("sql", "ask", ODD),
        ("sql", "run", "SELECT 1 FROM ctl.run"),
        ("sql", "eval", "--canned"),
        ("ask", ODD, "--sql"),
    ):
        result = cli(*args, ASSIST_FREE_SQL="false")
        assert result.exit_code == 64, (args, result.output)
        assert "ASSIST_FREE_SQL=true" in result.output


def test_schema(cli: Any) -> None:
    result = cli("sql", "schema")
    assert result.exit_code == 0, result.output
    assert "ctl.run (~" in result.stdout and "client_id bigint PII" in result.stdout
    as_json = json.loads(cli("sql", "schema", "--json").stdout)
    assert "ctl.run" in {t["name"] for t in as_json["tables"]}


def test_ask_writes_checks_and_runs(cli: Any) -> None:
    result = cli("sql", "ask", ODD)
    assert result.exit_code == 0, result.output
    assert "attempt 1: valid" in result.stdout and "| SELECT" in result.stdout
    assert "3 rows" in result.stdout and "watermark" in result.stdout
    body = json.loads(cli("sql", "ask", ODD, "--json").stdout)
    assert body["ran"] and body["result"]["name"] == "free_sql"
    assert body["result"]["rows"][1] == ["e1_p1_core_banking", "watermark", 7]
    checked = json.loads(cli("sql", "ask", ODD, "--no-run", "--json").stdout)
    assert not checked["ran"] and checked["attempts"][0]["valid"] and "result" not in checked
    unknown = cli("sql", "ask", "What colour is the sky?")
    assert unknown.exit_code == 0 and "wrote no query" in unknown.stdout


def test_run_applies_the_same_guards(cli: Any) -> None:
    ok = cli("sql", "run", "SELECT client_sk, client_id FROM gold.dim_client ORDER BY 1", "--json")
    assert ok.exit_code == 0, ok.output
    body = json.loads(ok.stdout)
    assert body["params"]["masked"] == ["client_id"] and body["rows"][0][1] == "•••"
    for sql, says in (
        ("DELETE FROM ctl.run", "DELETE"),
        ("SELECT * FROM src.transaction", "src.transaction"),
        ("SELECT nope FROM ctl.run", "UndefinedColumn"),
    ):
        result = cli("sql", "run", sql)
        assert result.exit_code == 64, result.output
        assert says in result.output


def test_eval_with_the_canned_sql_is_exact(cli: Any) -> None:
    result = cli("sql", "eval", "--canned", "--json")
    assert result.exit_code == 0, result.output
    body = json.loads(result.stdout)
    assert body["accuracy_pct"] == 100.0 and body["failures"] == [] and body["canned"]
    text = cli("sql", "eval", "--canned", "--only", "runs_by_status")
    assert text.exit_code == 0 and "accuracy 100.0% (1/1)" in text.stdout


def test_eval_reports_failures_and_min_accuracy(cli: Any, tmp_path: Path) -> None:
    # the offline writer has no query for this golden question: it fails
    result = cli("sql", "eval", "--only", "success_rate", "--min-accuracy", "50")
    assert result.exit_code == 4, result.output
    assert "accuracy 0.0% (0/1)" in result.stdout
    missing = cli("sql", "eval", "--golden", str(tmp_path / "nope.yaml"))
    assert missing.exit_code == 64 and "no golden file" in missing.output


def test_health_reports_sql(cli: Any) -> None:
    body = json.loads(cli("health", "--json").stdout)
    assert body["sql"]["enabled"] is True and body["sql"]["configured"] is True
    off = json.loads(cli("health", "--json", ASSIST_FREE_SQL="false").stdout)
    assert off["sql"] == {"enabled": False}


def test_ask_no_sql_still_answers(cli: Any) -> None:
    result = cli("ask", f"{ODD} cli", "--no-sql", "--json")
    assert result.exit_code == 0, result.output
    body = json.loads(result.stdout)
    assert "sql" not in [p["kind"] for p in body["plan"]]
