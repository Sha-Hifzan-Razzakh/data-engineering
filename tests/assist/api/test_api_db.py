"""/api/v1/assist on the Inspector app: every route, its errors, the API key, the mount."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any

import pytest
from fastapi.testclient import TestClient

import de_assist.api as assist_api
from de_assist.retrieval.search import DocIndex
from de_core.inspect.api import create_app
from de_core.inspect.demo import DemoSummary
from de_core.inspect.settings import Settings
from tests.assist.graph.fixtures import P1, REPO, make_assistant

pytestmark = pytest.mark.db

API = "/api/v1/assist"
UNKNOWN = "00000000-0000-0000-0000-000000000000"
QUESTION = "How reliable was P1 run in the last 11 days? api-check"


def _app(demo: DemoSummary, doc_index: Any, *, api_key: str | None = None) -> Any:
    app = create_app(Settings(dsn=demo.dsn, repo_root=REPO, api_key=api_key))
    assistant, _ = make_assistant(demo.dsn, doc_index)
    assist_api.install(app, assistant=assistant)
    return app


@pytest.fixture(scope="module")
def client(demo_db: DemoSummary, doc_index: DocIndex) -> Iterator[TestClient]:
    with TestClient(_app(demo_db, doc_index)) as c:
        yield c


@pytest.fixture(scope="module")
def asked(client: TestClient) -> dict[str, Any]:
    r = client.post(f"{API}/ask", json={"question": QUESTION})
    assert r.status_code == 200, r.text
    body: dict[str, Any] = r.json()
    return body


def _error(r: Any, status: int, code: str) -> str:
    assert r.status_code == status, r.text
    body = r.json()
    assert set(body) == {"error"} and body["error"]["code"] == code
    message: str = body["error"]["message"]
    return message


# --- health, ask -------------------------------------------------------------------------------


def test_health(client: TestClient) -> None:
    body = client.get(f"{API}/health").json()
    assert body["status"] == "ok"
    assert body["profile"] == "offline" and body["planner"] == "rules"
    assert body["llm"] == {"provider": "fake", "model": "evidence-echo", "configured": True}
    assert body["qdrant"]["status"] == "ok" and body["store"] == "ok"
    assert body["index"]["chunks"] > 0 and body["index"]["documents"] == 2
    assert len(body["config_hash"]) == 64


def test_ask_returns_the_stored_analysis(asked: dict[str, Any]) -> None:
    assert asked["status"] in ("answered", "flagged")
    assert set(asked) >= {
        "analysis_id",
        "conversation_id",
        "question",
        "standalone_question",
        "answer",
        "plan",
        "checks",
        "requested_as_of",
        "analysed_at",
        "data_as_of_min",
        "data_as_of_max",
        "business_as_of_max",
        "sources",
        "run_ids",
        "reruns",
        "trace",
    }
    d1 = asked["sources"][0]
    assert d1["label"] == "D1" and d1["kind"] == "query" and d1["name"] == "run_list"
    assert d1["analysed_at"] and d1["data_as_of"] and d1["run_ids"]
    assert isinstance(d1["rows"], list) and isinstance(d1["rows"][0], list)
    assert d1["columns"][0] == "run_id"
    m1 = asked["sources"][1]
    assert m1["kind"] == "mart" and m1["recipe_run_id"] is not None
    assert asked["answer"]["claims"][0]["sources"]


def test_ask_errors(client: TestClient) -> None:
    assert "question" in _error(client.post(f"{API}/ask", json={}), 400, "BAD_REQUEST")
    _error(client.post(f"{API}/ask", json={"question": "   "}), 400, "BAD_REQUEST")
    _error(client.post(f"{API}/ask", json={"question": "x", "extra": 1}), 400, "BAD_REQUEST")
    _error(
        client.post(f"{API}/ask", json={"question": "x", "conversation_id": "nope"}),
        400,
        "BAD_REQUEST",
    )
    _error(
        client.post(f"{API}/ask", json={"question": "x", "conversation_id": UNKNOWN}),
        404,
        "NOT_FOUND",
    )


def test_ask_with_as_of_and_follow_up(client: TestClient, asked: dict[str, Any]) -> None:
    r = client.post(
        f"{API}/ask",
        json={
            "question": "And the quarantined rows by rule?",
            "conversation_id": asked["conversation_id"],
            "as_of": "2026-12-01T00:00:00Z",
            "allow_recipe_runs": False,
        },
    )
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["conversation_id"] == asked["conversation_id"]
    assert body["requested_as_of"] == "2026-12-01T00:00:00+00:00"
    as_of = datetime(2026, 12, 1, tzinfo=UTC)
    assert datetime.fromisoformat(body["sources"][0]["params"]["as_of"]) == as_of
    conv = client.get(f"{API}/conversations/{asked['conversation_id']}").json()
    assert [m["role"] for m in conv["messages"]][-2:] == ["user", "assistant"]
    assert conv["messages"][-1]["analysis_id"] == body["analysis_id"]
    assert set(conv) == {"conversation_id", "title", "created_at", "updated_at", "messages"}
    _error(client.get(f"{API}/conversations/{UNKNOWN}"), 404, "NOT_FOUND")


# --- analyses ----------------------------------------------------------------------------------


def test_list_analyses_with_filters(client: TestClient, asked: dict[str, Any]) -> None:
    def ids(**params: Any) -> list[str]:
        r = client.get(f"{API}/analyses", params={"page_size": 200, **params})
        assert r.status_code == 200, r.text
        return [i["analysis_id"] for i in r.json()["items"]]

    aid = asked["analysis_id"]
    assert ids(q="api-check") == [aid]
    assert aid in ids(status=asked["status"]) and aid not in ids(status="error")
    assert aid in ids(pipeline_id=P1)
    assert aid in ids(run_id=asked["run_ids"][0])
    day = asked["analysed_at"][:10]
    assert aid in ids(**{"from": day, "to": day})
    assert aid not in ids(**{"to": "2000-01-01"})
    assert aid in ids(**{"from": asked["analysed_at"], "to": asked["analysed_at"]})

    page = client.get(f"{API}/analyses", params={"q": "api-check"}).json()
    assert set(page) == {"items", "total", "page", "page_size"}
    assert set(page["items"][0]) == {
        "analysis_id",
        "conversation_id",
        "question",
        "standalone_question",
        "status",
        "answer_text",
        "requested_as_of",
        "analysed_at",
        "data_as_of_min",
        "data_as_of_max",
        "business_as_of_max",
        "model",
        "latency_ms",
        "cost_usd",
        "rerun_of",
        "source_count",
    }
    assert client.get(f"{API}/analyses", params={"page_size": 999}).json()["page_size"] == 200
    _error(client.get(f"{API}/analyses", params={"page": 0}), 400, "BAD_REQUEST")
    _error(client.get(f"{API}/analyses", params={"run_id": "x"}), 400, "BAD_REQUEST")


def test_get_rerun_compare(client: TestClient, asked: dict[str, Any]) -> None:
    aid = asked["analysis_id"]
    got = client.get(f"{API}/analyses/{aid}").json()
    assert got["analysis_id"] == aid and got["sources"] == asked["sources"]
    assert got["trace"]["evidence"]

    r = client.post(f"{API}/analyses/{aid}/rerun")
    assert r.status_code == 200, r.text
    again = r.json()
    assert again["rerun_of"] == aid and again["analysis_id"] != aid
    assert client.get(f"{API}/analyses/{aid}").json()["reruns"] == [again["analysis_id"]]

    diff = client.get(f"{API}/analyses/{aid}/compare/{again['analysis_id']}").json()
    assert set(diff) == {"a", "b", "answer_changed", "status_changed", "sources", "summary"}
    assert diff["sources"][0]["match"] == "both"
    assert set(diff["sources"][0]["diff"]) == {
        "key",
        "added",
        "removed",
        "changed",
        "counts",
        "partial",
    }

    _error(client.get(f"{API}/analyses/{UNKNOWN}"), 404, "NOT_FOUND")
    _error(client.get(f"{API}/analyses/not-a-uuid"), 404, "NOT_FOUND")
    _error(client.post(f"{API}/analyses/{UNKNOWN}/rerun"), 404, "NOT_FOUND")
    _error(client.get(f"{API}/analyses/{aid}/compare/{UNKNOWN}"), 404, "NOT_FOUND")


# --- queries -----------------------------------------------------------------------------------


def test_queries_catalog_and_run(client: TestClient) -> None:
    items = client.get(f"{API}/queries").json()["items"]
    run_list = next(i for i in items if i["name"] == "run_list")
    assert set(run_list) == {"name", "description", "grain", "columns", "sources", "params_schema"}
    assert "days" in run_list["params_schema"]["properties"]

    r = client.post(f"{API}/queries/run_list/run", json={"params": {"days": 30, "pipeline_id": P1}})
    assert r.status_code == 200, r.text
    body = r.json()
    assert set(body) == {
        "name",
        "params",
        "columns",
        "rows",
        "row_count",
        "truncated",
        "as_of",
        "sql_sha256",
        "missing_sources",
    }
    assert body["columns"] == run_list["columns"] and body["rows"]
    assert set(body["as_of"]) == {"analysed_at", "data_as_of", "business_as_of", "run_ids"}
    assert body["params"]["since"] and body["row_count"] == len(body["rows"])

    assert client.post(f"{API}/queries/pipelines_status/run").status_code == 200
    _error(client.post(f"{API}/queries/nope/run", json={"params": {}}), 404, "NOT_FOUND")
    _error(
        client.post(f"{API}/queries/run_list/run", json={"params": {"days": 0}}), 400, "BAD_REQUEST"
    )
    _error(
        client.post(f"{API}/queries/run_list/run", json={"params": {"colour": 1}}),
        400,
        "BAD_REQUEST",
    )
    _error(client.post(f"{API}/queries/run_list/run", json={"days": 1}), 400, "BAD_REQUEST")


# --- recipes and marts -------------------------------------------------------------------------


def test_recipes_runs_and_marts(client: TestClient) -> None:
    items = client.get(f"{API}/recipes").json()["items"]
    names = [i["name"] for i in items]
    assert "run_reliability_daily" in names and names == sorted(names)
    item = next(i for i in items if i["name"] == "step_duration_profile")
    assert set(item) == {
        "name",
        "version",
        "description",
        "mart",
        "inputs",
        "key",
        "columns",
        "params_schema",
        "schedule",
        "latest_run",
    }

    url = f"{API}/recipes/step_duration_profile/run"
    r = client.post(url, json={"params": {"days": 21}}, headers={"X-Assist-Caller": "ui"})
    assert r.status_code == 200, r.text
    ran = r.json()
    assert set(ran) == {
        "recipe",
        "version",
        "params",
        "recipe_run_id",
        "reused",
        "mart",
        "columns",
        "rows",
        "row_count",
        "truncated",
        "as_of",
    }
    assert ran["reused"] is False and ran["params"]["days"] == 21
    again = client.post(url, json={"params": {"days": 21}}).json()
    assert again["reused"] is True and again["recipe_run_id"] == ran["recipe_run_id"]
    fresh = client.post(url, json={"params": {"days": 21}, "reuse": False}).json()
    assert fresh["reused"] is False and fresh["recipe_run_id"] != ran["recipe_run_id"]

    runs = client.get(f"{API}/recipes/step_duration_profile/runs").json()
    assert set(runs) == {"items", "total", "page", "page_size"}
    by_id = {x["recipe_run_id"]: x for x in runs["items"]}
    assert by_id[ran["recipe_run_id"]]["triggered_by"] == "ui"
    assert by_id[fresh["recipe_run_id"]]["triggered_by"] == "api"
    assert runs["items"][0]["recipe_run_id"] == fresh["recipe_run_id"]  # newest first
    assert set(runs["items"][0]) >= {"status", "started_at", "data_as_of", "run_ids", "inputs"}

    latest = next(
        i
        for i in client.get(f"{API}/recipes").json()["items"]
        if i["name"] == "step_duration_profile"
    )["latest_run"]
    assert latest["recipe_run_id"] == fresh["recipe_run_id"]

    mart = client.get(f"{API}/marts/step_duration_profile").json()
    assert mart["recipe_run_id"] == fresh["recipe_run_id"]
    assert mart["key"] == ["pipeline_id", "step"] and mart["rows"]
    assert mart["run"]["recipe_run_id"] == fresh["recipe_run_id"]
    assert mart["total"] == fresh["row_count"]
    one = client.get(
        f"{API}/marts/step_duration_profile",
        params={"recipe_run_id": ran["recipe_run_id"], "page_size": 1},
    ).json()
    assert one["recipe_run_id"] == ran["recipe_run_id"] and len(one["rows"]) == 1

    _error(client.post(f"{API}/recipes/nope/run", json={}), 404, "NOT_FOUND")
    _error(client.post(url, json={"params": {"days": "x"}}), 400, "BAD_REQUEST")
    _error(client.post(url, json={"params": {"colour": 1}}), 400, "BAD_REQUEST")
    _error(client.get(f"{API}/recipes/nope/runs"), 404, "NOT_FOUND")
    _error(client.get(f"{API}/marts/nope"), 404, "NOT_FOUND")
    other = client.post(f"{API}/recipes/run_reliability_daily/run", json={}).json()
    _error(
        client.get(
            f"{API}/marts/step_duration_profile",
            params={"recipe_run_id": other["recipe_run_id"]},
        ),
        404,
        "NOT_FOUND",
    )


# --- key, mount --------------------------------------------------------------------------------


def test_api_key_rule(demo_db: DemoSummary, doc_index: DocIndex) -> None:
    with TestClient(_app(demo_db, doc_index, api_key="s3cret")) as c:
        _error(c.get(f"{API}/queries"), 401, "UNAUTHORIZED")
        _error(c.get(f"{API}/health", headers={"X-API-Key": "wrong"}), 401, "UNAUTHORIZED")
        assert c.get(f"{API}/queries", headers={"X-API-Key": "s3cret"}).status_code == 200


def _assist_paths(app: Any) -> list[str]:
    paths: dict[str, Any] = app.openapi()["paths"]
    assert any(p.startswith("/api/v1/inspect/") for p in paths)
    return [p for p in paths if p.startswith(API)]


def test_inspector_without_assist_enabled_has_no_assist_routes(
    demo_db: DemoSummary, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("ASSIST_ENABLED", raising=False)
    app = create_app(Settings(dsn=demo_db.dsn, repo_root=REPO))
    assert _assist_paths(app) == []
    monkeypatch.setenv("ASSIST_ENABLED", "false")
    assert _assist_paths(create_app(Settings(dsn=demo_db.dsn, repo_root=REPO))) == []
    with TestClient(app) as c:
        assert c.get(f"{API}/health").status_code == 404
        assert c.get("/api/v1/inspect/health").json()["db"] == "ok"


def test_assist_enabled_mounts_and_builds_from_the_environment(
    demo_db: DemoSummary, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ASSIST_ENABLED", "true")
    monkeypatch.setenv("ASSIST_DSN", demo_db.dsn)
    monkeypatch.setenv("ASSIST_CONFIG", str(REPO / "configs" / "assist.yaml"))
    app = create_app(Settings(dsn=demo_db.dsn, repo_root=REPO))
    paths = _assist_paths(app)
    assert f"{API}/ask" in paths and f"{API}/marts/{{recipe}}" in paths
    with TestClient(app) as c:
        health = c.get(f"{API}/health").json()
        assert health["status"] == "ok", health
        assert health["index"]["exists"] is False  # nothing indexed in the in-memory Qdrant
        assert c.get(f"{API}/queries").status_code == 200
        r = c.post(f"{API}/queries/freshness/run", json={"params": {"pipeline_id": P1}})
        assert r.status_code == 200 and r.json()["rows"]
        assert c.get("/api/v1/inspect/health").json()["db"] == "ok"


def test_assist_that_cannot_start_answers_503(
    demo_db: DemoSummary, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ASSIST_ENABLED", "1")
    monkeypatch.delenv("ASSIST_DSN", raising=False)
    monkeypatch.delenv("E1BANK_DSN", raising=False)
    app = create_app(Settings(dsn=demo_db.dsn, repo_root=REPO))
    with TestClient(app) as c:
        health = c.get(f"{API}/health").json()
        assert health["status"] == "unavailable" and "ASSIST_DSN" in health["error"]
        assert "ASSIST_DSN" in _error(c.get(f"{API}/queries"), 503, "UNAVAILABLE")
        assert c.get("/api/v1/inspect/health").status_code == 200


def test_triggered_by_header() -> None:
    assert assist_api.triggered_by("ui") == "ui"
    assert assist_api.triggered_by(" UI ") == "ui"
    assert assist_api.triggered_by(None) == "api"
    assert assist_api.triggered_by("cli") == "api"
