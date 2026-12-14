"""End-to-end smoke test: the built app and the API, served together, on the demo database.

Run after ``de-inspect demo`` and with ``de-inspect serve`` listening::

    python inspector/scripts/smoke.py --base http://127.0.0.1:8090

Checks that ``/inspect/`` serves the built app and its script, and that every screen's API call
returns data with the fields the screens read. Exits non-zero on the first failure.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import urllib.request
from typing import Any


def fetch(url: str) -> tuple[int, str]:
    with urllib.request.urlopen(url, timeout=30) as resp:
        return resp.status, resp.read().decode("utf-8")


def get_json(base: str, path: str) -> Any:
    status, body = fetch(f"{base}/api/v1/inspect{path}")
    if status != 200:
        raise AssertionError(f"{path}: HTTP {status}")
    return json.loads(body)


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
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except AssertionError as exc:
        print(f"FAIL {exc}")
        sys.exit(1)
