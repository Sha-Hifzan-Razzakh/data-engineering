"""/api/v1/assist with model-written SQL (SPEC 16.7): on, off, and every guard."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import pytest
from fastapi.testclient import TestClient

import de_assist.api as assist_api
from de_core.inspect.api import create_app
from de_core.inspect.demo import DemoSummary
from de_core.inspect.settings import Settings
from tests.assist.graph.fixtures import REPO, EmptyDocs, make_assistant
from tests.assist.sql.test_workflow_db import ODD, SQL, assistant

pytestmark = pytest.mark.db

API = "/api/v1/assist"


def _client(assist: Any, demo: DemoSummary) -> TestClient:
    app = create_app(Settings(dsn=demo.dsn, repo_root=REPO))
    assist_api.install(app, assistant=assist)
    return TestClient(app)


@pytest.fixture(scope="module")
def on(demo_db: DemoSummary) -> Iterator[TestClient]:
    script = {
        ODD: SQL,
        "Which steps failed?": "SELECT run_id, step FROM ctl.step_log "
        "WHERE status = 'failed' ORDER BY run_id",
        "Read the sources": "SELECT * FROM src.x",
    }
    with _client(assistant(demo_db.dsn, script), demo_db) as c:
        yield c


@pytest.fixture(scope="module")
def off(demo_db: DemoSummary) -> Iterator[TestClient]:
    a, _ = make_assistant(demo_db.dsn, EmptyDocs())
    with _client(a, demo_db) as c:
        yield c


def _error(r: Any, status: int, code: str) -> str:
    assert r.status_code == status, r.text
    body = r.json()
    assert body["error"]["code"] == code
    message: str = body["error"]["message"]
    return message


def test_health_says_whether_it_is_on(on: TestClient, off: TestClient) -> None:
    body = on.get(f"{API}/health").json()
    assert body["sql"]["enabled"] is True
    assert body["sql"]["prompt_version"] == "sql.v1" and body["sql"]["limit"] == 500
    assert "gold.*" in body["sql"]["allow"]
    assert off.get(f"{API}/health").json()["sql"] == {"enabled": False}


def test_the_sql_routes_answer_404_when_off(off: TestClient) -> None:
    for method, path, body in (
        ("GET", "/sql/schema", None),
        ("POST", "/sql/generate", {"question": ODD}),
        ("POST", "/sql/run", {"sql": "SELECT 1 FROM ctl.run"}),
    ):
        r = off.request(method, f"{API}{path}", json=body)
        assert "ASSIST_FREE_SQL=true" in _error(r, 404, "NOT_FOUND")


def test_ask_refuses_allow_sql_when_off(off: TestClient) -> None:
    r = off.post(f"{API}/ask", json={"question": ODD, "allow_sql": True})
    assert "ASSIST_FREE_SQL" in _error(r, 400, "BAD_REQUEST")
    r = off.post(f"{API}/ask", json={"question": f"{ODD} off", "allow_sql": False})
    assert r.status_code == 200


def test_schema(on: TestClient) -> None:
    body = on.get(f"{API}/sql/schema").json()
    names = {t["name"] for t in body["tables"]}
    assert {"ctl.run", "gold.dim_client"} <= names and "src.transaction" not in names
    client = next(t for t in body["tables"] if t["name"] == "gold.dim_client")
    assert any(c["name"] == "client_id" and c["pii"] for c in client["columns"])
    assert body["text"].startswith("Every analytics.* mart") and len(body["sha256"]) == 64


def test_generate_writes_and_checks_but_does_not_run(on: TestClient) -> None:
    body = on.post(f"{API}/sql/generate", json={"question": ODD}).json()
    assert body["valid"] is True and body["problems"] == []
    assert body["sql"].startswith("SELECT") and body["tables"] == ["ctl.pipeline_entity"]
    assert body["explanation"] == "scripted" and len(body["attempts"]) == 1
    bad = on.post(f"{API}/sql/generate", json={"question": "Read the sources"}).json()
    assert bad["valid"] is False and "src.x" in bad["problems"][0]
    assert len(bad["attempts"]) == 2  # a rejection is repaired once
    none = on.post(f"{API}/sql/generate", json={"question": "zebras?"}).json()
    assert none["valid"] is False and none["sql"] == ""
    assert "wrote no query" in none["problems"][0]


def test_run_takes_edited_sql_through_the_same_guards(on: TestClient) -> None:
    r = on.post(f"{API}/sql/run", json={"sql": SQL, "question": ODD})
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["name"] == "free_sql" and body["generated_sql"].startswith("SELECT")
    assert body["columns"] == ["pipeline_id", "load_type", "entities"]
    assert body["params"]["question"] == ODD and body["as_of"]["analysed_at"]
    masked = on.post(f"{API}/sql/run", json={"sql": "SELECT client_id FROM gold.dim_client"})
    assert masked.json()["params"]["masked"] == ["client_id"]
    for sql, says in (
        ("DELETE FROM ctl.run", "DELETE"),
        ("SELECT * FROM silver.client", "silver.client"),
        ("SELECT pg_sleep(5) FROM ctl.run", "pg_sleep"),
        ("SELECT 1 FROM ctl.run; SELECT 2 FROM ctl.run", "exactly one statement"),
    ):
        message = _error(on.post(f"{API}/sql/run", json={"sql": sql}), 400, "BAD_REQUEST")
        assert message.startswith("rejected:") and says in message
    message = _error(
        on.post(f"{API}/sql/run", json={"sql": "SELECT nope FROM ctl.run"}), 400, "BAD_REQUEST"
    )
    assert message.startswith("database: UndefinedColumn")
    _error(on.post(f"{API}/sql/run", json={"sql": SQL, "extra": 1}), 400, "BAD_REQUEST")


def test_ask_with_sql_keeps_it_in_the_sources(on: TestClient) -> None:
    r = on.post(f"{API}/ask", json={"question": ODD, "allow_sql": True})
    assert r.status_code == 200, r.text
    body = r.json()
    d1 = body["sources"][0]
    assert d1["name"] == "free_sql" and d1["params"]["sql"].startswith("SELECT")
    assert body["checks"]["evidence"][0]["generated"] is True
    assert body["plan"][0]["kind"] == "sql" and body["prompt_version"] == "answer.v2"
    stored = on.get(f"{API}/analyses/{body['analysis_id']}").json()
    assert stored["sources"][0]["params"]["sql"] == d1["params"]["sql"]
    assert stored["trace"]["sql"][0]["ran"] is True
