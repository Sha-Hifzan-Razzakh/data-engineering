"""End-to-end smoke test: the built app and the API, served together, on the demo database.

Run after ``de-inspect demo`` and with ``de-inspect serve`` listening::

    python inspector/scripts/smoke.py --base http://127.0.0.1:8090

Checks that ``/inspect/`` serves the built app and its script, and that every screen's API call
returns data with the fields the screens read. When the server mounts Assist
(``ASSIST_ENABLED=true``) its health, catalogs and an analysis are checked too, and with
model-written SQL on (``ASSIST_FREE_SQL=true``, offline profile) its schema, a generated and run
query and a refused one. Exits non-zero on the first failure.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import urllib.error
import urllib.request
from typing import Any

#: A question the offline SQL writer knows (de_assist.sql.generate.OFFLINE_SCRIPT).
SQL_QUESTION = "How many entities does each pipeline load, by load type?"


def fetch(url: str) -> tuple[int, str]:
    with urllib.request.urlopen(url, timeout=30) as resp:
        return resp.status, resp.read().decode("utf-8")


def get_json(base: str, path: str) -> Any:
    status, body = fetch(f"{base}/api/v1/inspect{path}")
    if status != 200:
        raise AssertionError(f"{path}: HTTP {status}")
    return json.loads(body)


def assist_call(base: str, method: str, path: str, body: Any = None) -> tuple[int, Any]:
    """One /api/v1/assist call: (status, parsed body); an HTTP error is returned, not raised."""
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(
        f"{base}/api/v1/assist{path}",
        data=data,
        method=method,
        headers={"Accept": "application/json", "Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=300) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"null")


def check_assist(base: str) -> None:
    status, health = assist_call(base, "GET", "/health")
    if status == 404:
        print("--  assist is not mounted (ASSIST_ENABLED is off): skipped")
        return
    need(status == 200 and health["status"] in ("ok", "degraded"), "assist /health answers")
    need(len(assist_call(base, "GET", "/queries")[1]["items"]) >= 10, "assist query catalog")
    need(len(assist_call(base, "GET", "/recipes")[1]["items"]) >= 8, "assist recipe catalog")
    status, asked = assist_call(base, "POST", "/ask", {"question": "How reliable was P1?"})
    need(status == 200 and asked["status"] != "error" and asked["sources"], "assist answers")
    if not (health.get("sql") or {}).get("enabled"):
        need(assist_call(base, "GET", "/sql/schema")[0] == 404, "/sql/* is 404 while it is off")
        return
    schema = assist_call(base, "GET", "/sql/schema")[1]
    names = {t["name"] for t in schema["tables"]}
    need("ctl.run" in names and not any(n.startswith("src.") for n in names), "sql schema")
    status, made = assist_call(base, "POST", "/sql/generate", {"question": SQL_QUESTION})
    need(status == 200 and made["valid"] and made["sql"], "sql generate writes a valid query")
    status, ran = assist_call(base, "POST", "/sql/run", {"sql": made["sql"]})
    ok = status == 200 and ran["name"] == "free_sql" and ran["rows"] and ran["as_of"]["analysed_at"]
    need(ok, "sql run returns stamped rows")
    status, refused = assist_call(base, "POST", "/sql/run", {"sql": "DELETE FROM ctl.run"})
    need(status == 400 and "DELETE" in refused["error"]["message"], "sql run refuses a DELETE")
    status, masked = assist_call(
        base, "POST", "/sql/run", {"sql": "SELECT client_id FROM gold.dim_client"}
    )
    need(status == 200 and masked["params"]["masked"] == ["client_id"], "sql run masks PII")


def need(cond: bool, what: str) -> None:
    if not cond:
        raise AssertionError(what)
    print(f"ok  {what}")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", default="http://127.0.0.1:8090")
    base = parser.parse_args().base.rstrip("/")

    status, html = fetch(f"{base}/inspect/")
    need(status == 200 and '<div id="root">' in html, "/inspect/ serves the app")
    scripts = re.findall(r'src="(/inspect/assets/[^"]+\.js)"', html)
    need(bool(scripts), "index.html references its script bundle")
    status, _ = fetch(f"{base}{scripts[0]}")
    need(status == 200, f"{scripts[0]} is served")
    need(json.loads(fetch(f"{base}/health")[1])["db"] == "ok", "/health reports the database ok")

    overview = get_json(base, "/overview?days=30")
    has_runs = overview["tiles"]["runs"] > 0 and len(overview["series"]) > 0
    need(has_runs, "overview has runs and a series")
    pipelines = get_json(base, "/pipelines")["items"]
    need(any(p["pipeline_id"] == "e1_p1_core_banking" for p in pipelines), "P1 pipeline is listed")
    detail = get_json(base, "/pipelines/e1_p1_core_banking")
    has_entities = len(detail["entities"]) > 0 and bool(detail["config"]["yaml"])
    need(has_entities, "pipeline page has entities and YAML")
    runs = get_json(base, "/runs?page_size=200")
    need(runs["total"] > 0, "runs list is not empty")
    statuses = {r["status"] for r in runs["items"]}
    need({"succeeded", "failed"} <= statuses, "demo has succeeded and failed runs")
    run_id = next(r["run_id"] for r in runs["items"] if r["pipeline_id"] == "e1_p1_core_banking")
    report = get_json(base, f"/runs/{run_id}")
    need(len(report["steps"]) > 0 and "entities" in report, f"run report {run_id} has steps")
    entity = detail["entities"][0]["entity"]
    ent = get_json(base, f"/pipelines/e1_p1_core_banking/entities/{entity}")
    need(len(ent["columns"]) > 0, f"entity page {entity} has its column map")
    rows = get_json(base, f"/entities/e1_p1_core_banking/{entity}/rows?layer=bronze&page_size=5")
    need(rows["pii_masked"] is True and len(rows["items"]) > 0, "entity rows come back, PII masked")
    need(get_json(base, "/quarantine?status=all")["total"] > 0, "quarantine has rows")
    need(len(get_json(base, "/backfills")["items"]) > 0, "backfills are listed")
    need(len(get_json(base, "/schedules")["items"]) > 0, "schedules are listed")
    status, csv_body = fetch(f"{base}/api/v1/inspect/runs.csv")
    need(status == 200 and csv_body.startswith("run_id"), "runs.csv downloads")
    check_assist(base)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except AssertionError as exc:
        print(f"FAIL {exc}")
        sys.exit(1)
