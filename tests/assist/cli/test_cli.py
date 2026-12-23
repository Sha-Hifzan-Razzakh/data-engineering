"""``de-assist`` without a database: parsing, exit codes, output, the dry-run index, help."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
import typer
from typer.testing import CliRunner, Result

from de_assist import __version__
from de_assist.cli import (
    answer_exit_code,
    app,
    parse_params,
    parse_time,
    render_analysis,
    table,
)

REPO = Path(__file__).resolve().parents[3]
UNREACHABLE = "postgresql://nobody@127.0.0.1:1/none?connect_timeout=1"


def run(*args: str, **env: str | None) -> Result:
    base: dict[str, str | None] = {
        "ASSIST_PROFILE": "offline",
        "ASSIST_CONFIG": str(REPO / "configs" / "assist.yaml"),
    }
    return CliRunner().invoke(app, list(args), env={**base, **env})


# --------------------------------------------------------------------------- parsing
def test_param_values_are_json_when_they_parse_else_text() -> None:
    assert parse_params(
        [
            "days=30",
            "pipeline_id=e1_p1_core_banking",
            "mismatches_only=true",
            "since=2026-12-18",
            "cert=null",
            'label="P1"',
            "ratio=0.5",
            "tags=[1,2]",
            "empty=",
            "q=a=b",
        ]
    ) == {
        "days": 30,
        "pipeline_id": "e1_p1_core_banking",
        "mismatches_only": True,
        "since": "2026-12-18",
        "cert": None,
        "label": "P1",
        "ratio": 0.5,
        "tags": [1, 2],
        "empty": "",
        "q": "a=b",
    }


@pytest.mark.parametrize("bad", [["days"], ["=3"], ["days=1", "days=2"]])
def test_malformed_params_are_refused(bad: list[str]) -> None:
    with pytest.raises(typer.BadParameter):
        parse_params(bad)


def test_times_are_utc_and_a_date_covers_its_day() -> None:
    assert parse_time("2026-12-18") == datetime(2026, 12, 18, tzinfo=UTC)
    end = parse_time("2026-12-18", end_of_day=True)
    assert end == datetime(2026, 12, 18, 23, 59, 59, 999999, tzinfo=UTC)
    assert parse_time("2026-12-18T09:30:00") == datetime(2026, 12, 18, 9, 30, tzinfo=UTC)
    assert parse_time("2026-12-18T09:30:00Z") == datetime(2026, 12, 18, 9, 30, tzinfo=UTC)
    dubai = parse_time("2026-12-18T13:30:00+04:00")
    assert dubai == datetime(2026, 12, 18, 9, 30, tzinfo=UTC)
    with pytest.raises(typer.BadParameter):
        parse_time("yesterday")


@pytest.mark.parametrize(
    ("status", "code"),
    [("answered", 0), ("partial", 0), ("no_answer", 0), ("flagged", 0), ("error", 4)],
)
def test_an_answer_exits_0_unless_the_analysis_failed(status: str, code: int) -> None:
    assert answer_exit_code(status) == code


# --------------------------------------------------------------------------- output
def test_table_cuts_long_cells_and_shows_missing_values() -> None:
    text = table(("a", "b"), [(None, "x" * 60), (True, {"k": 1})], width=10)
    lines = text.splitlines()
    assert lines[0].startswith("a ") and "| b" in lines[0]
    assert lines[2].split("|")[0].strip() == "-"
    assert lines[2].split("|")[1].strip() == "x" * 9 + "…"
    assert lines[3].split("|")[1].strip() == '{"k":1}'


def _analysis(**over: Any) -> dict[str, Any]:
    a: dict[str, Any] = {
        "analysis_id": "11111111-1111-1111-1111-111111111111",
        "conversation_id": "22222222-2222-2222-2222-222222222222",
        "question": "How reliable was P1?",
        "standalone_question": "How reliable was P1?",
        "status": "flagged",
        "answer": {
            "text": "P1 succeeded 91.7% of runs [D1].",
            "claims": [
                {"text": "P1 succeeded 91.7% of runs", "sources": ["D1"], "issues": []},
                {"text": "It ran 99 times", "sources": ["D1"], "issues": ["unsupported_figure:99"]},
            ],
        },
        "checks": {
            "plan_problems": [],
            "skipped_steps": [
                {"kind": "recipe", "name": "run_reliability_daily", "reason": "recipe runs off"}
            ],
            "step_errors": [],
        },
        "requested_as_of": "2026-12-18T23:59:59.999999+00:00",
        "analysed_at": "2026-12-22T10:00:00+00:00",
        "data_as_of_min": "2026-12-18T08:00:00+00:00",
        "data_as_of_max": "2026-12-18T09:00:00+00:00",
        "business_as_of_max": None,
        "model": "evidence-echo",
        "latency_ms": 12,
        "tokens_in": 10,
        "tokens_out": 5,
        "cost_usd": 0.0,
        "rerun_of": None,
        "reruns": [],
        "error": None,
        "sources": [
            {
                "label": "D1",
                "kind": "query",
                "name": "run_list",
                "params": {"pipeline_id": "e1_p1_core_banking", "days": 7},
                "row_count": 12,
                "truncated": False,
                "analysed_at": "2026-12-22T10:00:00+00:00",
                "data_as_of": "2026-12-18T09:00:00+00:00",
                "business_as_of": None,
                "run_ids": list(range(1, 13)),
                "recipe_run_id": None,
            },
            {
                "label": "S1",
                "kind": "doc",
                "name": "docs/guide/troubleshooting.md",
                "params": {},
                "doc_key": "docs/guide/troubleshooting.md",
                "doc_version": "abcdef1234567890",
                "commit_sha": None,
                "section": "Troubleshooting / Inspector",
                "analysed_at": "2026-12-20T00:00:00+00:00",
            },
        ],
    }
    a.update(over)
    return a


def test_analysis_shows_status_answer_sources_with_their_times_and_ids() -> None:
    text = render_analysis(_analysis())
    assert "status          flagged" in text
    assert "asked as of     2026-12-18T23:59:59.999999+00:00" in text
    assert "P1 succeeded 91.7% of runs [D1]." in text
    assert "! It ran 99 times [D1] unsupported_figure:99" in text
    assert "[D1] query run_list  pipeline_id=e1_p1_core_banking days=7" in text
    assert "12 rows · analysed 2026-12-22T10:00:00+00:00" in text
    assert "data as of 2026-12-18T09:00:00+00:00 · business as of -" in text
    assert "runs 1, 2, 3, 4, 5, 6, 7, 8 (+4 more)" in text
    assert "[S1] doc docs/guide/troubleshooting.md  section: Troubleshooting / Inspector" in text
    assert "version abcdef123456 · commit - · indexed 2026-12-20T00:00:00+00:00" in text
    assert "skipped recipe run_reliability_daily: recipe runs off" in text
    assert "analysis        11111111-1111-1111-1111-111111111111" in text


def test_analysis_without_sources_or_answer_text() -> None:
    text = render_analysis(
        _analysis(status="error", answer={}, sources=[], error="planner failed", checks={})
    )
    assert "planner failed" in text and "Sources (0)" in text


# --------------------------------------------------------------------------- commands
def test_version_and_help() -> None:
    assert run("version").stdout.strip() == __version__
    for args in (
        ["--help"],
        ["index", "--help"],
        ["ask", "--help"],
        ["queries", "run", "--help"],
        ["recipe", "run", "--help"],
        ["analyses", "list", "--help"],
        ["health", "--help"],
    ):
        result = run(*args)
        assert result.exit_code == 0, (args, result.output)
        assert "Usage" in result.stdout


def test_usage_errors_exit_64() -> None:
    assert run("--profile", "cloud", "version").exit_code == 64
    assert run("no-such-command").exit_code == 64
    assert run("ask").exit_code == 64  # no question
    assert run("ask", "   ").exit_code == 64
    assert run("ask", "q", "--as-of", "last week").exit_code == 64
    assert run("queries", "run", "run_list", "--param", "days").exit_code == 64


def test_a_bad_profile_in_the_environment_is_a_configuration_error() -> None:
    result = run("index", "--dry-run", ASSIST_PROFILE="cloud")
    assert result.exit_code == 4
    assert "configuration error: ASSIST_PROFILE" in result.stderr


def test_commands_that_read_say_which_dsn_is_missing() -> None:
    no_dsn: dict[str, str | None] = {"INSPECT_DSN": None, "E1BANK_DSN": None, "E1_DSN": None}
    result = run("queries", "run", "run_list", **no_dsn)
    assert result.exit_code == 64 and "INSPECT_DSN" in result.stderr
    result = run("recipe", "run", "--scheduled", ASSIST_DSN=None, **no_dsn)
    assert result.exit_code == 64 and "ASSIST_DSN" in result.stderr
    result = run("analyses", "list", ASSIST_DSN=None, **no_dsn)
    assert result.exit_code == 64 and "ASSIST_DSN" in result.stderr


def test_recipe_run_needs_a_name_or_scheduled_not_both() -> None:
    env = {"ASSIST_DSN": UNREACHABLE, "INSPECT_DSN": UNREACHABLE}
    assert run("recipe", "run", **env).exit_code == 64
    assert run("recipe", "run", "freshness_sla", "--scheduled", **env).exit_code == 64
    assert run("recipe", "run", "--scheduled", "--triggered-by", "ui", **env).exit_code == 64


def test_the_default_profile_without_keys_is_a_configuration_error() -> None:
    result = run(
        "--profile",
        "default",
        "ask",
        "How reliable was P1?",
        ASSIST_DSN=UNREACHABLE,
        INSPECT_DSN=UNREACHABLE,
        OPENAI_API_KEY=None,
        OPENROUTER_API_KEY=None,
        QDRANT_URL="http://127.0.0.1:1",
    )
    assert result.exit_code == 4
    assert "configuration error" in result.stderr and "OPENAI_API_KEY" in result.stderr


def test_query_and_recipe_catalogs_need_no_database() -> None:
    result = run("queries", "list")
    assert result.exit_code == 0 and "run_list" in result.stdout
    items = json.loads(run("queries", "list", "--json").stdout)["items"]
    run_list = next(i for i in items if i["name"] == "run_list")
    assert run_list["columns"][0] == "run_id" and "ctl.run" in run_list["sources"]
    assert "properties" in run_list["params_schema"]

    result = run("recipes", "list")
    assert result.exit_code == 0 and "run_reliability_daily" in result.stdout
    recipes = {r["name"]: r for r in json.loads(run("recipes", "list", "--json").stdout)["items"]}
    assert recipes["bank_quarter_movers"]["schedule"] == "weekly"
    assert recipes["run_reliability_daily"]["mart"] == "analytics.run_reliability_daily"


def test_index_dry_run_lists_the_corpus_and_writes_nothing(tmp_path: Path) -> None:
    result = run("--qdrant-path", str(tmp_path / "q"), "index", "--dry-run", "--json")
    assert result.exit_code == 0, result.output
    out = json.loads(result.stdout)
    keys = {f["doc_key"]: f["source_kind"] for f in out["files"]}
    assert keys["README.md"] == "guide"
    assert keys["docs/e1/runbooks/backfill.md"] == "runbook"
    assert keys["airflow/config/dags/e1_analytics_daily.yaml"] == "dag"
    assert keys["docs/guide/assist-user-guide.md"] == "guide"
    assert sum(out["by_kind"].values()) == len(out["files"])
    assert out["collection"].startswith("assist__hash_bow_256__256__")
    assert not (tmp_path / "q").exists()  # nothing opened

    one = run("index", "--dry-run", "docs/guide/troubleshooting.md")
    assert one.exit_code == 0
    assert "1 files would be indexed" in one.stdout and "guide 1" in one.stdout


def test_offline_health_without_databases_is_degraded() -> None:
    result = run("health", "--json", ASSIST_DSN=UNREACHABLE, INSPECT_DSN=UNREACHABLE)
    assert result.exit_code == 4
    out = json.loads(result.stdout)
    assert out["status"] == "degraded" and out["profile"] == "offline"
    assert out["qdrant"] == {"status": "ok", "location": "memory"}
    assert out["index"]["exists"] is False
    assert out["read_db"].startswith("error") and out["store"].startswith("error")
    assert out["llm"]["configured"] and out["planner"] == "rules"
