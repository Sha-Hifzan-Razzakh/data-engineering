"""The inspector API with FastAPI's TestClient against the demo database."""

from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from de_core.inspect import db, pipelines, runs
from de_core.inspect.api import PREFIX, create_app
from de_core.inspect.demo import DemoSummary
from de_core.inspect.settings import Settings, default_repo_root

ROOT = default_repo_root()
P1 = "e1_p1_core_banking"
ERROR_CODES = {"NOT_FOUND", "BAD_REQUEST", "UNAUTHORIZED", "DB_UNAVAILABLE"}


@pytest.fixture(scope="module")
def client(demo: DemoSummary) -> Iterator[TestClient]:
    with TestClient(create_app(Settings(dsn=demo.dsn, repo_root=ROOT))) as c:
        yield c


def get(client: TestClient, path: str, **params: Any) -> Any:
    res = client.get(PREFIX + path, params=params)
    assert res.status_code == 200, res.text
    return res.json()


def keys(value: Any) -> Any:
    """The key structure of a JSON value (dict keys recursively, first list item)."""
    if isinstance(value, dict):
        return {k: keys(v) for k, v in value.items()}
    if isinstance(value, list):
        return [keys(value[0])] if value and isinstance(value[0], dict | list) else []
    return None


def assert_error(res: Any, status: int, code: str) -> None:
    assert res.status_code == status, res.text
    body = res.json()
    assert set(body) == {"error"} and set(body["error"]) == {"code", "message"}
    assert body["error"]["code"] == code and body["error"]["message"]


@pytest.mark.db
def test_every_endpoint_returns_the_read_model_shape(client: TestClient, demo: DemoSummary) -> None:
    run_id, bid = demo.quarantine_run, demo.backfills[0]
    with db.connect(demo.dsn) as conn:
        expected = {
            "/pipelines": pipelines.list_pipelines(conn, ROOT),
            f"/pipelines/{P1}": pipelines.pipeline_detail(conn, ROOT, P1),
            "/runs": runs.list_runs(conn),
            f"/runs/{run_id}": runs.run_report(conn, run_id),  # type: ignore[arg-type]
        }
    for path, value in expected.items():
        # the API's JSON has exactly the read model's keys (nothing dropped, nothing added)
        assert keys(get(client, path)) == keys(json.loads(json.dumps(value))), path
    assert get(client, "/runs")["items"] == expected["/runs"]["items"]

    paths = [
        "/health",
        "/overview",
        "/pipelines",
        f"/pipelines/{P1}",
        f"/pipelines/{P1}/runs",
        f"/pipelines/{P1}/entities/transaction",
        "/runs",
        f"/runs/{run_id}",
        f"/runs/{run_id}/rows?entity=transaction&layer=quarantine",
        f"/entities/{P1}/transaction/rows?layer=silver",
        "/quarantine",
        "/quarantine/summary",
        "/backfills",
        f"/backfills/{bid}",
        "/schedules",
    ]
    for path in paths:
        res = client.get(PREFIX + path)
        assert res.status_code == 200, (path, res.text)
    assert get(client, "/health") == {"status": "ok", "db": "ok", "version": "0.1.0"}
    o = get(client, "/overview", days=30)
    assert o["days"] == 30 and len(o["series"]) == 30
    report = get(client, f"/runs/{demo.resumed_run}")
    tx = next(e for e in report["entities"] if e["entity"] == "transaction")
    assert set(tx["window"]) == {"from", "to"}  # serialised with the spec's names
    entity = get(client, f"/pipelines/{P1}/entities/transaction")
    assert set(entity["watermark_history"][0]) == {"run_id", "from", "to", "ended_at"}
    assert get(client, f"/pipelines/{P1}")["observability"]["freshness_max_minutes"] == 15


@pytest.mark.db
def test_rows_endpoints_mask_pii(client: TestClient, demo: DemoSummary) -> None:
    body = get(client, f"/runs/{demo.resumed_run}/rows", entity="transaction", page_size=200)
    assert body["pii_masked"] is True
    row = next(i for i in body["items"] if i["trans_id"] == 105)
    assert row["account"] == "•••"
    silver = get(client, f"/entities/{P1}/client/rows", layer="silver")
    assert {i["gender"] for i in silver["items"]} == {"•••"}
    with TestClient(create_app(Settings(dsn=demo.dsn, repo_root=ROOT, show_pii=True))) as c:
        shown = c.get(
            f"{PREFIX}/runs/{demo.resumed_run}/rows",
            params={"entity": "transaction", "page_size": 200},
        ).json()
    assert shown["pii_masked"] is False
    assert next(i for i in shown["items"] if i["trans_id"] == 105)["account"] == "87144583"


@pytest.mark.db
def test_filters_paging_and_cap(client: TestClient, demo: DemoSummary) -> None:
    capped = get(client, "/runs", page_size=500)
    assert capped["page_size"] == 200 and capped["total"] == 14
    assert [r["run_id"] for r in get(client, "/runs", status="failed")["items"]] == [
        demo.failed_run
    ]
    assert [r["run_id"] for r in get(client, "/runs", mode="backfill")["items"]] == [
        demo.backfill_run
    ]
    breach = get(client, "/runs", has_breach="true")["total"]
    clean = get(client, "/runs", has_breach="false")["total"]
    assert breach + clean == 14 and breach > 0
    assert get(client, "/runs", date_from="2999-01-01")["total"] == 0
    assert get(client, f"/pipelines/{P1}/runs", page=2, page_size=5)["page"] == 2
    q = get(client, "/quarantine", status="open", page_size=2)
    assert q["total"] == 5 and len(q["items"]) == 2 and q["pii_masked"] is True


@pytest.mark.db
def test_csv(client: TestClient) -> None:
    res = client.get(PREFIX + "/runs.csv", params={"pipeline_id": P1})
    assert res.status_code == 200
    assert res.headers["content-type"].startswith("text/csv")
    lines = res.text.strip().split("\n")
    assert lines[0].split(",") == list(runs.RUN_COLUMNS)
    assert len(lines) == 1 + 11
    failed = client.get(PREFIX + "/runs.csv", params={"status": "failed"}).text.strip()
    assert len(failed.split("\n")) == 2 and ",failed,4," in failed


@pytest.mark.db
def test_errors(client: TestClient) -> None:
    assert_error(client.get(PREFIX + "/pipelines/nope"), 404, "NOT_FOUND")
    assert_error(client.get(PREFIX + "/pipelines/nope/runs"), 404, "NOT_FOUND")
    assert_error(client.get(PREFIX + f"/pipelines/{P1}/entities/nope"), 404, "NOT_FOUND")
    assert_error(client.get(PREFIX + "/runs/999999"), 404, "NOT_FOUND")
    assert_error(client.get(PREFIX + "/backfills/999"), 404, "NOT_FOUND")
    assert_error(client.get(PREFIX + "/no-such-endpoint"), 404, "NOT_FOUND")
    assert_error(client.get(PREFIX + "/runs/abc"), 400, "BAD_REQUEST")
    assert_error(client.get(PREFIX + "/runs", params={"status": "done"}), 400, "BAD_REQUEST")
    assert_error(client.get(PREFIX + "/runs", params={"page": 0}), 400, "BAD_REQUEST")
    assert_error(client.get(PREFIX + "/overview", params={"days": 0}), 400, "BAD_REQUEST")
    assert_error(
        client.get(PREFIX + f"/entities/{P1}/transaction/rows", params={"layer": "gold"}),
        400,
        "BAD_REQUEST",
    )
    assert_error(client.get(PREFIX + "/runs/1/rows"), 400, "BAD_REQUEST")  # entity missing


@pytest.mark.db
def test_api_key(demo: DemoSummary) -> None:
    app = create_app(Settings(dsn=demo.dsn, repo_root=ROOT, api_key="s3cret"))
    with TestClient(app) as c:
        assert_error(c.get(PREFIX + "/pipelines"), 401, "UNAUTHORIZED")
        assert_error(c.get(PREFIX + "/pipelines", headers={"X-API-Key": "no"}), 401, "UNAUTHORIZED")
        assert c.get(PREFIX + "/pipelines", headers={"X-API-Key": "s3cret"}).status_code == 200
        assert c.get("/health").json()["db"] == "ok"  # the root health check needs no key


def test_no_database_is_503() -> None:
    with TestClient(create_app(Settings(dsn=None, repo_root=ROOT))) as c:
        assert_error(c.get(PREFIX + "/pipelines"), 503, "DB_UNAVAILABLE")
        health = c.get(PREFIX + "/health").json()
        assert health == {"status": "ok", "db": "error", "version": "0.1.0"}
        schedules = c.get(PREFIX + "/schedules")  # needs no database
        assert schedules.status_code == 200 and schedules.json()["items"]
        spec = c.get("/openapi.json").json()
        assert f"{PREFIX}/runs/{{run_id}}" in spec["paths"]


def test_static_app_is_mounted_only_when_built(tmp_path: Path) -> None:
    with TestClient(create_app(Settings(dsn=None, repo_root=tmp_path))) as c:
        assert c.get("/inspect/").status_code == 404
    dist = tmp_path / "inspector" / "dist"
    dist.mkdir(parents=True)
    (dist / "index.html").write_text("<!doctype html><title>Inspector</title>")
    with TestClient(create_app(Settings(dsn=None, repo_root=tmp_path))) as c:
        root = c.get("/", follow_redirects=False)
        assert root.status_code in (302, 307) and root.headers["location"] == "/inspect/"
        page = c.get("/inspect/")
        assert page.status_code == 200 and "Inspector" in page.text
        assert c.get(PREFIX + "/schedules").status_code == 200  # routers still win


def test_cors_is_off_by_default_and_on_for_listed_origins() -> None:
    preflight = {
        "Origin": "http://localhost:5173",
        "Access-Control-Request-Method": "GET",
    }
    with TestClient(create_app(Settings(dsn=None, repo_root=ROOT))) as c:
        res = c.get(PREFIX + "/schedules", headers={"Origin": "http://localhost:5173"})
        assert "access-control-allow-origin" not in res.headers
    app = create_app(Settings(dsn=None, repo_root=ROOT, cors_origins=("http://localhost:5173",)))
    with TestClient(app) as c:
        res = c.options(PREFIX + "/schedules", headers=preflight)
        assert res.headers["access-control-allow-origin"] == "http://localhost:5173"
