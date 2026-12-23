"""``de-assist`` end to end on the Inspector demo database, offline profile, the document index in
Qdrant local mode on disk (``--qdrant-path``), so ``index`` and later ``ask`` calls share it.

The demo database is shared with the graph and API tests: assertions are on what these tests
created (their ids, unique params), never on table totals.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import psycopg
import pytest
from typer.testing import CliRunner, Result

from de_assist.cli import DONE_STATUSES, app, prune_recipe_runs, scheduled_recipes
from de_core.inspect.demo import DemoSummary
from tests.assist.graph.fixtures import P1

pytestmark = pytest.mark.db

REPO = Path(__file__).resolve().parents[3]
UUID_RE = re.compile(r"^analysis\s+([0-9a-f-]{36})$", re.M)


@pytest.fixture(scope="module")
def qdrant_dir(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Path]:
    yield tmp_path_factory.mktemp("qdrant") / "index"


@pytest.fixture(scope="module")
def cli(cli_demo: DemoSummary, qdrant_dir: Path) -> Any:
    """``cli(*args, **env)``: the CLI over the demo database and the shared on-disk index."""

    def invoke(*args: str, **env: str | None) -> Result:
        base: dict[str, str | None] = {
            "ASSIST_PROFILE": "offline",
            "ASSIST_CONFIG": str(REPO / "configs" / "assist.yaml"),
            "INSPECT_DSN": cli_demo.dsn,
            "ASSIST_DSN": cli_demo.dsn,
            "INSPECT_SHOW_PII": None,
        }
        argv = ["--qdrant-path", str(qdrant_dir), *args]
        return CliRunner().invoke(app, argv, env={**base, **env})

    return invoke


@pytest.fixture(scope="module")
def indexed(cli: Any) -> dict[str, Any]:
    result = cli("index", "--json")
    assert result.exit_code == 0, result.output
    report: dict[str, Any] = json.loads(result.stdout)
    return report


def _json(result: Result) -> Any:
    assert result.exit_code == 0, result.output
    return json.loads(result.stdout)


def _scalar(dsn: str, query: str, params: Any = None) -> Any:
    with psycopg.connect(dsn) as conn:
        row = conn.execute(query, params).fetchone()
    return None if row is None else row[0]


# --------------------------------------------------------------------------- index
def test_index_writes_the_corpus_once_then_skips_unchanged_files(
    cli: Any, indexed: dict[str, Any]
) -> None:
    assert indexed["files_indexed"] > 20 and indexed["files_failed"] == 0
    assert indexed["chunks"] > 100 and indexed["collection"].startswith("assist__")
    again = _json(cli("index", "--json"))
    assert again["files_indexed"] == 0 and again["files_unchanged"] == indexed["files_indexed"]

    one = cli("index", "docs/guide/troubleshooting.md")
    assert one.exit_code == 0
    assert "0 indexed, 1 unchanged, 0 removed, 0 failed" in one.stdout

    health = _json(cli("health", "--json"))
    assert health["status"] == "ok"
    assert health["qdrant"] == {"status": "ok", "location": "path"}
    assert health["index"]["documents"] == indexed["files_indexed"]
    assert health["read_db"] == "ok" and health["store"] == "ok"


def test_rebuild_fills_a_new_collection_and_switches_to_it(
    cli: Any, indexed: dict[str, Any]
) -> None:
    before = _json(cli("health", "--json"))["index"]["physical"]
    rebuilt = _json(cli("index", "--rebuild", "--json"))
    assert rebuilt["rebuilt"] is True and rebuilt["files_indexed"] == indexed["files_indexed"]
    after = _json(cli("health", "--json"))["index"]
    assert after["physical"] != before and after["documents"] == indexed["files_indexed"]


# --------------------------------------------------------------------------- ask
def test_ask_prints_the_answer_with_timestamped_sources_and_stores_it(
    cli: Any, indexed: dict[str, Any], cli_demo: DemoSummary
) -> None:
    result = cli("ask", "How reliable was P1 in the last 9 days?")
    assert result.exit_code == 0, result.output
    out = result.stdout
    status = re.search(r"^status\s+(\w+)$", out, re.M)
    assert status and status.group(1) in DONE_STATUSES
    assert re.search(r"^\s+\[D1\] query run_list .*pipeline_id=e1_p1_core_banking", out, re.M)
    assert re.search(r"^\s+\[M1\] mart run_reliability_daily ", out, re.M)
    assert re.search(r"^\s+\[S1\] doc ", out, re.M)  # the index on disk was found
    assert re.search(r"· analysed 20\d\d-.* · data as of 20\d\d-.* · business as of ", out)
    assert re.search(r"^\s+recipe run \d+ · \d+ rows", out, re.M)
    match = UUID_RE.search(out)
    assert match
    analysis_id = match.group(1)

    shown = cli("analyses", "show", analysis_id)
    assert shown.exit_code == 0
    assert "How reliable was P1 in the last 9 days?" in shown.stdout
    assert analysis_id in shown.stdout and "[D1] query run_list" in shown.stdout
    full = _json(cli("analyses", "show", analysis_id, "--json"))
    assert full["analysis_id"] == analysis_id and full["trace"]["timings_ms"]
    d1 = full["sources"][0]
    assert d1["label"] == "D1" and d1["analysed_at"] and d1["data_as_of"] and d1["run_ids"]

    listed = _json(cli("analyses", "list", "--since", full["analysed_at"][:10], "--json"))
    assert analysis_id in {i["analysis_id"] for i in listed["items"]}
    run_id = str(d1["run_ids"][0])
    by_run = _json(cli("analyses", "list", "--run-id", run_id, "--page-size", "200", "--json"))
    assert analysis_id in {i["analysis_id"] for i in by_run["items"]}
    by_pipeline = _json(
        cli("analyses", "list", "--pipeline", P1, "--search", "last 9 days", "--json")
    )
    assert analysis_id in {i["analysis_id"] for i in by_pipeline["items"]}
    other_status = "error" if full["status"] != "error" else "answered"
    none = _json(
        cli("analyses", "list", "--status", other_status, "--search", "last 9 days", "--json")
    )
    assert analysis_id not in {i["analysis_id"] for i in none["items"]}
    before = _json(cli("analyses", "list", "--until", "2000-01-01", "--json"))
    assert before["items"] == []
    human = cli("analyses", "list", "--search", "last 9 days")
    assert human.exit_code == 0 and analysis_id in human.stdout


def test_ask_json_as_of_and_a_follow_up_in_the_same_conversation(
    cli: Any, indexed: dict[str, Any]
) -> None:
    first = _json(cli("ask", "Which P1 steps failed?", "--as-of", "2030-01-01", "--json"))
    assert first["status"] in DONE_STATUSES
    assert first["requested_as_of"] == "2030-01-01T23:59:59.999999+00:00"
    kinds = {s["kind"] for s in first["sources"]}
    assert "query" in kinds
    for s in first["sources"]:
        assert s["analysed_at"]
    follow = _json(
        cli(
            "ask",
            "And how reliable was P1 in the last 9 days?",
            "--conversation",
            first["conversation_id"],
            "--json",
        )
    )
    assert follow["conversation_id"] == first["conversation_id"]

    unknown = cli("ask", "Hi?", "--conversation", "00000000-0000-0000-0000-000000000000")
    assert unknown.exit_code == 64 and "not found" in unknown.stderr
    assert cli("analyses", "show", "not-an-id").exit_code == 64


def test_ask_without_recipe_runs_cites_no_new_mart(cli: Any, cli_demo: DemoSummary) -> None:
    before = _scalar(cli_demo.dsn, "SELECT count(*) FROM assist.recipe_run")
    rec = _json(
        cli("ask", "How reliable was P1 in the last 13 days?", "--no-recipe-runs", "--json")
    )
    assert rec["status"] in DONE_STATUSES
    assert _scalar(cli_demo.dsn, "SELECT count(*) FROM assist.recipe_run") == before
    skipped = rec["checks"]["skipped_steps"]
    assert any(s["kind"] == "recipe" for s in skipped) or any(
        s["kind"] == "mart" for s in rec["sources"]
    )


# --------------------------------------------------------------------------- queries
def test_queries_run_prints_the_raw_rows_with_their_as_of(cli: Any, cli_demo: DemoSummary) -> None:
    result = cli("queries", "run", "run_list", "-p", f"pipeline_id={P1}", "-p", "days=30")
    assert result.exit_code == 0, result.output
    lines = result.stdout.splitlines()
    assert lines[0].startswith("run_list: ") and "rows" in lines[0]
    assert any(line.startswith("data_as_of      20") for line in lines)
    header = next(line for line in lines if line.startswith("run_id "))
    assert [c.strip() for c in header.split(" | ")[:3]] == ["run_id", "pipeline_id", "status"]

    out = _json(cli("queries", "run", "run_list", "--param", f"pipeline_id={P1}", "--json"))
    assert out["name"] == "run_list" and out["columns"][0] == "run_id"
    assert {r[0] for r in out["rows"]} & set(cli_demo.p1_runs)
    assert out["params"]["pipeline_id"] == P1 and out["params"]["since"]
    assert out["as_of"]["analysed_at"] and out["as_of"]["run_ids"]
    assert len(out["sql_sha256"]) == 64

    truncated = _json(cli("queries", "run", "run_list", "-p", "limit=1", "-p", "days=30", "--json"))
    assert truncated["row_count"] == 1 and truncated["truncated"] is True

    assert cli("queries", "run", "nope").exit_code == 64
    bad = cli("queries", "run", "run_list", "-p", "days=many")
    assert bad.exit_code == 64 and "days" in bad.stderr
    assert cli("queries", "run", "run_list", "-p", "colour=red").exit_code == 64


# --------------------------------------------------------------------------- recipes
def test_recipe_run_computes_then_reuses_and_no_reuse_computes_again(
    cli: Any, cli_demo: DemoSummary
) -> None:
    args = ("recipe", "run", "run_reliability_daily", "-p", "days=17", "-p", f"pipeline_id={P1}")
    first = _json(cli(*args, "--json"))
    assert first["reused"] is False and first["mart"] == "analytics.run_reliability_daily"
    assert first["columns"][:2] == ["pipeline_id", "day"] and first["rows"]
    assert first["params"]["days"] == 17 and first["as_of"]["data_as_of"]
    second = _json(cli(*args, "--json"))
    assert second["reused"] is True and second["recipe_run_id"] == first["recipe_run_id"]
    human = cli(*args)
    assert human.exit_code == 0
    assert f"recipe run {first['recipe_run_id']} (reused, inputs unchanged)" in human.stdout
    third = _json(cli(*args, "--no-reuse", "--json"))
    assert third["reused"] is False and third["recipe_run_id"] != first["recipe_run_id"]
    by = _scalar(
        cli_demo.dsn,
        "SELECT triggered_by FROM assist.recipe_run WHERE recipe_run_id = %s",
        (third["recipe_run_id"],),
    )
    assert by == "cli"

    assert cli("recipe", "run", "nope").exit_code == 64
    assert cli("recipe", "run", "run_reliability_daily", "-p", "days=lots").exit_code == 64


def test_scheduled_recipes_run_each_due_recipe_once(
    cli: Any, cli_demo: DemoSummary, monkeypatch: pytest.MonkeyPatch
) -> None:
    first = _json(cli("recipe", "run", "--scheduled", "--json"))
    outcomes = {o["recipe"]: o for o in first["outcomes"]}
    assert "run_reliability_daily" in outcomes and "bank_quarter_movers" in outcomes
    assert {o["status"] for o in outcomes.values()} <= {"ran", "reused", "not_due"}
    second = _json(cli("recipe", "run", "--scheduled", "--json"))
    for o in second["outcomes"]:
        assert o["status"] in ("not_due", "reused"), o
    human = cli("recipe", "run", "--scheduled", "--triggered-by", "airflow")
    assert human.exit_code == 0 and "not_due" in human.stdout

    # the Airflow callable: same work, a return code instead of an exit status
    monkeypatch.setenv("INSPECT_DSN", cli_demo.dsn)
    monkeypatch.setenv("ASSIST_DSN", cli_demo.dsn)
    assert scheduled_recipes(triggered_by="airflow") == 0


def test_a_failing_scheduled_recipe_exits_4(
    cli: Any, cli_demo: DemoSummary, monkeypatch: pytest.MonkeyPatch
) -> None:
    from de_assist.analytics import runner
    from de_assist.analytics.recipe import RecipeError

    def boom(*args: Any, **kwargs: Any) -> Any:
        raise RecipeError("inputs truncated")

    monkeypatch.setattr(
        runner, "DUE_AFTER", {"daily": runner.timedelta(0), "weekly": runner.timedelta(0)}
    )
    monkeypatch.setattr(runner, "run_recipe", boom)
    result = cli("recipe", "run", "--scheduled")
    assert result.exit_code == 4
    assert "failed" in result.stdout and "inputs truncated" in result.stdout
    monkeypatch.setenv("INSPECT_DSN", cli_demo.dsn)
    monkeypatch.setenv("ASSIST_DSN", cli_demo.dsn)
    assert scheduled_recipes() == 4


# --------------------------------------------------------------------------- prune (A5)
def test_recipes_prune_reports_then_deletes_old_superseded_runs(
    cli: Any, cli_demo: DemoSummary, monkeypatch: pytest.MonkeyPatch
) -> None:
    args = ("recipe", "run", "run_reliability_daily", "-p", "days=23", "--no-reuse", "--json")
    old = _json(cli(*args))["recipe_run_id"]
    newest = _json(cli(*args))["recipe_run_id"]
    with psycopg.connect(cli_demo.dsn) as conn:
        conn.execute(
            "UPDATE assist.recipe_run SET started_at = started_at - interval '200 days',"
            " analysed_at = analysed_at - interval '200 days' WHERE recipe_run_id = %s",
            (old,),
        )
    dry = _json(cli("recipes", "prune", "--json"))
    assert dry["execute"] is False and old in dry["recipe_run_ids"]
    assert newest not in dry["recipe_run_ids"]
    assert dry["recipes"]["run_reliability_daily"]["mart_rows"] > 0
    assert (
        _scalar(
            cli_demo.dsn, "SELECT count(*) FROM assist.recipe_run WHERE recipe_run_id = %s", (old,)
        )
        == 1
    )

    human = cli("recipes", "prune", "--older-than-days", "100", "--execute")
    assert human.exit_code == 0, human.output
    assert "deleted 1 recipe runs" in human.stdout and "run_reliability_daily" in human.stdout
    assert (
        _scalar(
            cli_demo.dsn, "SELECT count(*) FROM assist.recipe_run WHERE recipe_run_id = %s", (old,)
        )
        == 0
    )
    assert cli("recipes", "prune", "--older-than-days", "0").exit_code == 64

    # the Airflow callable of e1_analytics_daily's second task
    monkeypatch.setenv("ASSIST_DSN", cli_demo.dsn)
    assert prune_recipe_runs(older_than_days=90, execute=True) == 0
    assert (
        _scalar(
            cli_demo.dsn,
            "SELECT count(*) FROM assist.recipe_run WHERE recipe_run_id = %s",
            (newest,),
        )
        == 1
    )
