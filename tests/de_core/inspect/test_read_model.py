"""The inspector read model against the demo database (shapes per docs/inspector/SPEC.md)."""

from __future__ import annotations

from datetime import date, timedelta
from itertools import pairwise
from pathlib import Path

import psycopg
import pytest

from de_core.inspect import (
    backfills,
    db,
    entities,
    overview,
    pipelines,
    quarantine,
    rows,
    runs,
    schedules,
)
from de_core.inspect.demo import DemoSummary
from de_core.inspect.errors import BadRequest, NotFound
from de_core.inspect.pii import MASK
from de_core.inspect.settings import default_repo_root
from de_core.state import migrate

pytestmark = pytest.mark.db

ROOT: Path = default_repo_root()
P1 = "e1_p1_core_banking"
P2 = "e1_p2_fdic"

RUN_ROW_KEYS = set(runs.RUN_COLUMNS)
PIPELINE_ROW_KEYS = {
    "pipeline_id",
    "version",
    "owner",
    "description",
    "enabled",
    "config_hash",
    "applied_at",
    "entities",
    "tags",
    "last_run",
    "runs_7d",
    "rows_written_7d",
    "rows_quarantined_7d",
    "open_quarantine",
    "stale_entities",
    "schedule",
}
ENTITY_ROW_KEYS = {
    "entity",
    "source_table",
    "bronze",
    "silver",
    "load_type",
    "primary_key",
    "watermark_column",
    "overlap",
    "source_filter",
    "quarantine_table",
    "enabled",
    "columns",
    "pii_columns",
    "rules",
    "watermark",
    "rows",
    "open_quarantine",
}


# --- overview ---------------------------------------------------------------------------------


def test_overview_tiles_series_and_lists(conn: psycopg.Connection, demo: DemoSummary) -> None:
    o = overview.overview(conn, ROOT, days=7)
    assert set(o) == {"days", "generated_at", "tiles", "series", "failing", "freshness", "breaches"}
    tiles = o["tiles"]
    assert set(tiles) == {
        "pipelines",
        "enabled_pipelines",
        "runs",
        "succeeded",
        "failed",
        "skipped",
        "running",
        "rows_read",
        "rows_written",
        "rows_quarantined",
        "breaches",
        "stale_entities",
        "open_quarantine",
    }
    assert tiles["pipelines"] == 2 and tiles["enabled_pipelines"] == 2
    assert tiles["runs"] == tiles["succeeded"] + tiles["failed"] + tiles["skipped"]
    assert tiles["failed"] == 1 and tiles["skipped"] == 1 and tiles["running"] == 0
    assert tiles["breaches"] > 0 and tiles["open_quarantine"] == 5
    assert len(o["series"]) == 7
    assert [s["day"] for s in o["series"]] == sorted(s["day"] for s in o["series"])
    assert sum(s["succeeded"] + s["failed"] + s["skipped"] for s in o["series"]) == tiles["runs"]
    assert sum(1 for s in o["series"] if s["succeeded"]) >= 5  # history over the week
    assert [f["run_id"] for f in o["failing"]] == [demo.failed_run]
    failing = o["failing"][0]
    assert failing["failed_step"] == "extract" and failing["return_code"] == 4
    assert "injected failure" in failing["message"]
    assert {f["entity"] for f in o["freshness"]} >= {"transaction", "account"}
    fresh = o["freshness"][0]
    assert fresh["freshness_max_minutes"] == 15 and isinstance(fresh["stale"], bool)
    assert any(
        b["metric"] == "volume" and b["run_id"] == demo.quarantine_run for b in o["breaches"]
    )
    assert all(b["value"] is not None for b in o["breaches"])
    assert o["generated_at"].endswith("+00:00")
    assert overview.overview(conn, ROOT, days=1)["days"] == 1
    with pytest.raises(BadRequest):
        overview.overview(conn, ROOT, days=0)


# --- pipelines --------------------------------------------------------------------------------


def test_pipeline_list(conn: psycopg.Connection) -> None:
    items = {p["pipeline_id"]: p for p in pipelines.list_pipelines(conn, ROOT)["items"]}
    assert set(items) == {P1, P2}
    p1 = items[P1]
    assert set(p1) == PIPELINE_ROW_KEYS
    assert p1["entities"] == 8 and p1["tags"] == ["epic:e1", "domain:core-banking"]
    assert len(p1["config_hash"]) == 64
    assert p1["schedule"] == {
        "dag_id": "e1_berka_daily",
        "schedule": "0 1 * * *",
        "timezone": "Asia/Dubai",
    }
    assert set(p1["last_run"]) == {
        "run_id",
        "status",
        "return_code",
        "started_at",
        "ended_at",
        "duration_ms",
    }
    assert p1["runs_7d"]["failed"] == 1 and p1["runs_7d"]["skipped"] == 1
    assert p1["open_quarantine"] == 5 and p1["rows_quarantined_7d"] > 0
    assert items[P2]["schedule"]["dag_id"] == "e1_fdic_weekly"  # type: ignore[index]
    assert items[P2]["open_quarantine"] == 0  # tables exist, nothing quarantined
    assert items[P2]["stale_entities"] == 0  # no watermark entities


def test_pipeline_detail(conn: psycopg.Connection, demo: DemoSummary) -> None:
    d = pipelines.pipeline_detail(conn, ROOT, P1)
    assert set(d) == {"pipeline", "config", "entities", "rules", "gold", "observability"}
    cfg = d["config"]
    assert cfg["path"] == "specs/E1-uae-bank/P1-core-banking-batch/pipeline.yaml"
    assert "id: e1_p1_core_banking" in cfg["yaml"]
    assert cfg["hash"] == d["pipeline"]["config_hash"]
    versions = cfg["versions"]
    assert len(versions) == 2 and [v["current"] for v in versions] == [False, True]
    assert versions[1]["first_run_id"] == demo.quarantine_run
    assert set(versions[0]) == {
        "config_hash",
        "first_run_id",
        "first_seen",
        "last_seen",
        "runs",
        "current",
    }
    assert cfg["file_hash"] == versions[0]["config_hash"]  # the demo edited the config
    ents = {e["entity"]: e for e in d["entities"]}
    assert len(ents) == 8
    tx = ents["transaction"]
    assert set(tx) == ENTITY_ROW_KEYS
    assert tx["overlap"] == "00:05:00" and tx["primary_key"] == ["trans_id"]
    assert tx["pii_columns"] == 1 and tx["open_quarantine"] == 5
    assert tx["rows"]["estimated"] is False and tx["rows"]["silver"] > 250
    assert tx["watermark"]["last_run_id"] == demo.p1_runs[-1]
    assert ents["district"]["watermark"] is None  # full load: no watermark row
    rule = next(r for r in d["rules"] if r["rule_id"].endswith(".T02"))
    assert rule["quarantined_7d"] == 3 and rule["kind"] == "range"
    assert [g["table"] for g in d["gold"]][-4:] == [
        "gold.fact_transaction",
        "gold.fact_account_balance_daily",
        "gold.fact_loan",
        "gold.agg_account_month",
    ]
    assert all(g["rows"] is not None and g["estimated"] is False for g in d["gold"])
    assert d["observability"] == {
        "freshness_max_minutes": 15,
        "volume_band": 0.5,
        "null_rate": "key_columns",
        "distribution": ["amount_czk"],
    }
    assert pipelines.pipeline_detail(conn, ROOT, P2)["gold"] == []
    with pytest.raises(NotFound):
        pipelines.pipeline_detail(conn, ROOT, "nope")


# --- runs -------------------------------------------------------------------------------------


def test_run_list_paging_and_shape(conn: psycopg.Connection) -> None:
    first = runs.list_runs(conn, page=1, page_size=5)
    assert set(first) == {"items", "total", "page", "page_size"}
    assert first["total"] == 14 and len(first["items"]) == 5
    assert all(set(r) == RUN_ROW_KEYS for r in first["items"])
    second = runs.list_runs(conn, page=2, page_size=5)
    ids = [r["run_id"] for r in first["items"] + second["items"]]
    assert ids == sorted(ids, reverse=True) and len(set(ids)) == 10
    assert runs.list_runs(conn, page=9, page_size=5)["items"] == []
    with pytest.raises(BadRequest):
        runs.list_runs(conn, page_size=201)
    with pytest.raises(BadRequest):
        runs.list_runs(conn, page=0)


def test_run_filters(conn: psycopg.Connection, demo: DemoSummary) -> None:
    def ids(**kw: object) -> list[int]:
        f = runs.RunFilters(**kw)  # type: ignore[arg-type]
        return [r["run_id"] for r in runs.list_runs(conn, f, page_size=200)["items"]]

    assert ids(status="failed") == [demo.failed_run]
    assert ids(status="skipped") == [demo.skipped_run]
    assert ids(mode="backfill") == [demo.backfill_run]
    assert ids(mode="rebuild") == [demo.rebuild_run]
    assert set(ids(pipeline_id=P2)) == set(demo.p2_runs)
    breach, clean = ids(has_breach=True), ids(has_breach=False)
    assert demo.quarantine_run in breach and not set(breach) & set(clean)
    assert len(breach) + len(clean) == 14
    tomorrow = date.today() + timedelta(days=1)
    assert ids(date_from=tomorrow) == []
    assert len(ids(date_to=tomorrow)) == 14
    with pytest.raises(BadRequest):
        ids(status="done")
    with pytest.raises(NotFound):
        ids(pipeline_id="nope")


def test_run_rows_null_rules_and_config_changed(
    conn: psycopg.Connection, demo: DemoSummary
) -> None:
    by_id = {r["run_id"]: r for r in runs.list_runs(conn, page_size=200)["items"]}
    changed = [rid for rid, r in by_id.items() if r["config_changed"]]
    assert changed == [demo.quarantine_run]
    fdic = by_id[demo.p2_runs[0]]
    assert fdic["attempts"] is None and fdic["retries"] is None  # not recorded by P2
    assert fdic["mode"] == "api"
    gold = by_id[demo.p2_runs[-1]]
    assert gold["mode"] is None
    assert by_id[demo.p1_runs[0]]["attempts"] == 1 and by_id[demo.p1_runs[0]]["retries"] == 0
    assert by_id[demo.failed_run]["failed_step"] == "extract"  # type: ignore[index]
    assert by_id[demo.resumed_run]["failed_step"] is None  # type: ignore[index]  (succeeded)
    assert by_id[demo.skipped_run]["mode"] == "skipped"  # type: ignore[index]
    assert all(r["duration_ms"] is not None and r["duration_ms"] >= 0 for r in by_id.values())


def test_runs_csv(conn: psycopg.Connection) -> None:
    text = runs.to_csv(runs.runs_csv_rows(conn, runs.RunFilters(pipeline_id=P1)))
    lines = text.strip().split("\n")
    assert lines[0].split(",") == list(runs.RUN_COLUMNS)
    assert len(lines) == 1 + 11


def test_run_report_resumed_run(conn: psycopg.Connection, demo: DemoSummary) -> None:
    rid = demo.resumed_run
    assert rid is not None
    r = runs.run_report(conn, rid)
    assert set(r) == {"run", "steps", "entities", "quality", "observations"}
    run = r["run"]
    assert set(run) == RUN_ROW_KEYS | {
        "params",
        "previous_run_id",
        "next_run_id",
        "previous_config_hash",
    }
    assert run["attempts"] == 2 and run["status"] == "succeeded"
    assert run["previous_run_id"] == demo.failed_run and run["next_run_id"] == demo.skipped_run
    assert run["params"]["resumed_at"]
    steps = r["steps"]
    assert [s["step_no"] for s in steps] == list(range(1, len(steps) + 1))
    locks = [s for s in steps if s["step"] == "lock"]
    assert [s["attempt"] for s in locks] == [1, 2]
    failed = next(s for s in steps if s["step"] == "failed:transform")
    assert failed["status"] == "failed" and failed["attempt"] == 1
    assert locks[1]["step_no"] > failed["step_no"]  # the resumed attempt comes after
    assert set(steps[0]) == {
        "step_no",
        "step",
        "entity",
        "status",
        "return_code",
        "rows",
        "message",
        "started_at",
        "ended_at",
        "duration_ms",
        "attempt",
    }
    ents = {e["entity"]: e for e in r["entities"]}
    tx = ents["transaction"]
    assert tx["bronze_rows"] == 8 and tx["quarantined"] == 0
    assert [c["layer"] for c in tx["reconciliation"]][:2] == ["src", "bronze"]
    gold = [c for c in tx["reconciliation"] if c["layer"] == "gold"]
    assert gold and gold[0]["check"] == "transaction:gold" and gold[0]["amount_total"]
    assert tx["window"]["to"] == run["params"]["windows"]["transaction"]
    assert tx["window"]["from"] is not None and tx["window_note"] is None
    assert tx["watermark_after"] == tx["window"]["to"]
    assert ents["district"]["window"] is None and ents["district"]["window_note"] == "not_recorded"


def test_run_report_quality_and_observations(conn: psycopg.Connection, demo: DemoSummary) -> None:
    rid = demo.quarantine_run
    assert rid is not None
    r = runs.run_report(conn, rid)
    assert r["run"]["config_changed"] is True
    assert r["run"]["previous_config_hash"] != r["run"]["config_hash"]
    quality = {q["rule_id"].rsplit(".", 1)[-1]: q for q in r["quality"]}
    assert set(quality) == {"T02", "T03"}
    assert quality["T02"]["rows"] == 1 and quality["T02"]["severity"] == "error"
    assert quality["T03"]["action"] == "quarantine" and quality["T03"]["entity"] == "transaction"
    vol = next(
        o for o in r["observations"] if o["entity"] == "transaction" and o["metric"] == "volume"
    )
    assert vol["breached"] is True and vol["value"] > 250
    assert vol["expected_low"] is not None and vol["expected_high"] is not None
    assert 0 < len(vol["history"]) <= 10
    assert all(h["run_id"] < rid for h in vol["history"])
    assert [h["run_id"] for h in vol["history"]] == sorted(h["run_id"] for h in vol["history"])
    backfill = runs.run_report(conn, demo.backfill_run)  # type: ignore[arg-type]
    tx = next(e for e in backfill["entities"] if e["entity"] == "transaction")
    assert tx["window"]["from"] is not None and tx["window"]["to"] is None
    p2 = runs.run_report(conn, demo.p2_runs[0])
    assert [e["entity"] for e in p2["entities"]] == ["institution"]
    assert p2["entities"][0]["window"] is None
    assert p2["entities"][0]["watermark_after"] is None
    with pytest.raises(NotFound):
        runs.run_report(conn, 999_999)


# --- rows -------------------------------------------------------------------------------------


def test_run_rows_bronze_and_quarantine(conn: psycopg.Connection, demo: DemoSummary) -> None:
    rid = demo.quarantine_run
    assert rid is not None
    q = rows.run_rows(conn, rid, entity="transaction", layer="quarantine")
    assert q["total"] == 2 and q["pii_masked"] is True
    assert {"items", "total", "page", "page_size", "columns", "pii_masked"} <= set(q)
    cols = {c["name"]: c for c in q["columns"]}
    assert cols["account"]["pii"] is True and cols["trans_id"]["pii"] is False
    assert cols["trans_id"]["type"] == "integer"
    assert {i["rule_id"].rsplit(".", 1)[-1] for i in q["items"]} == {"T02", "T03"}
    b = rows.run_rows(conn, rid, entity="transaction", layer="bronze", page_size=50)
    assert b["total"] == 260 and len(b["items"]) == 50
    assert all(i["_run_id"] == rid for i in b["items"])
    page2 = rows.run_rows(conn, rid, entity="transaction", layer="bronze", page=2, page_size=50)
    assert b["items"][0]["trans_id"] != page2["items"][0]["trans_id"]
    with pytest.raises(BadRequest):
        rows.run_rows(conn, rid, entity="transaction", layer="silver")
    with pytest.raises(NotFound):
        rows.run_rows(conn, rid, entity="nope")
    with pytest.raises(NotFound):
        rows.run_rows(conn, 999_999, entity="transaction")


def test_pii_masked_by_default_and_shown_on_request(
    conn: psycopg.Connection, demo: DemoSummary
) -> None:
    rid = demo.resumed_run
    assert rid is not None

    def find(show: bool) -> dict[str, object]:
        out = rows.run_rows(conn, rid, entity="transaction", page_size=200, show_pii=show)
        assert out["pii_masked"] is not show
        return next(i for i in out["items"] if i["trans_id"] == 105)

    assert find(False)["account"] == MASK
    assert find(True)["account"] == "87144583"
    silver = rows.entity_rows(conn, P1, "client", layer="silver", page_size=5)
    assert silver["pii_masked"] is True
    assert {i["birth_date"] for i in silver["items"]} == {MASK}
    assert {c["name"] for c in silver["columns"] if c["pii"]} == {"birth_date", "gender"}
    shown = rows.entity_rows(conn, P1, "client", layer="silver", page_size=5, show_pii=True)
    assert shown["pii_masked"] is False and MASK not in {i["birth_date"] for i in shown["items"]}
    # null stays null when masked
    nulls = rows.entity_rows(conn, P1, "transaction", layer="silver", page_size=200)
    assert None in {i["counterparty_account"] for i in nulls["items"]}


def test_entity_rows_latest_first(conn: psycopg.Connection, demo: DemoSummary) -> None:
    b = rows.entity_rows(conn, P1, "transaction", layer="bronze", page_size=10)
    run_ids = [i["_run_id"] for i in b["items"]]
    assert run_ids == sorted(run_ids, reverse=True) and run_ids[0] == demo.p1_runs[-1]
    assert b["estimated"] is False and b["total"] > 260
    q = rows.entity_rows(conn, P1, "transaction", layer="quarantine")
    assert q["total"] == 6
    stamps = [i["quarantined_at"] for i in q["items"]]
    assert stamps == sorted(stamps, reverse=True)
    p2 = rows.entity_rows(conn, P2, "institution", layer="bronze", page_size=2)
    assert p2["total"] == 3 and isinstance(p2["items"][0]["payload"], dict)
    with pytest.raises(BadRequest):
        rows.entity_rows(conn, P1, "transaction", layer="gold")


# --- entity -----------------------------------------------------------------------------------


def test_entity_detail(conn: psycopg.Connection, demo: DemoSummary) -> None:
    e = entities.entity_detail(conn, ROOT, P1, "transaction")
    assert set(e) == {
        "entity",
        "columns",
        "rules",
        "layers",
        "watermark_history",
        "observations",
        "quarantine",
    }
    assert set(e["entity"]) == ENTITY_ROW_KEYS
    assert len(e["columns"]) == 12 and e["columns"][0]["ordinal"] == 1
    assert set(e["columns"][0]) == {
        "ordinal",
        "source_columns",
        "target_column",
        "target_type",
        "transform",
        "default_value",
        "is_pii",
        "references",
        "on_missing",
        "rule_ids",
    }
    pii = [c for c in e["columns"] if c["is_pii"]]
    assert [c["target_column"] for c in pii] == ["counterparty_account"]
    assert [lyr["layer"] for lyr in e["layers"]] == ["bronze", "silver", "quarantine"]
    assert all(lyr["last_ingested_at"] for lyr in e["layers"])
    history = e["watermark_history"]
    assert history[0]["from"] is None
    assert all(a["to"] == b["from"] for a, b in pairwise(history))
    assert demo.failed_run not in {h["run_id"] for h in history}
    metrics = {o["metric"]: o["points"] for o in e["observations"]}
    assert {"volume", "freshness_s", "null_rate:trans_id"} <= set(metrics)
    assert any(p["breached"] for p in metrics["volume"])
    assert set(metrics["volume"][0]) == {
        "run_id",
        "observed_at",
        "value",
        "low",
        "high",
        "breached",
    }
    q = e["quarantine"]
    assert (q["open"], q["resolved"], q["discarded"]) == (5, 0, 1)
    assert {r["rule_id"].rsplit(".", 1)[-1]: r["discarded"] for r in q["by_rule"]} == {
        "T02": 0,
        "T03": 1,
    }
    with pytest.raises(NotFound):
        entities.entity_detail(conn, ROOT, P1, "nope")
    with pytest.raises(NotFound):
        entities.entity_detail(conn, ROOT, "nope", "transaction")


# --- quarantine -------------------------------------------------------------------------------


def test_quarantine_list_and_summary(conn: psycopg.Connection, demo: DemoSummary) -> None:
    every = quarantine.list_quarantine(conn)
    assert every["total"] == 6 and every["pii_masked"] is True
    item = every["items"][0]
    assert set(item) == {
        "pipeline_id",
        "entity",
        "table",
        "quarantine_id",
        "rule_id",
        "failed_rules",
        "status",
        "run_id",
        "quarantined_at",
        "resolved_run_id",
        "key",
        "reason",
    }
    assert item["table"] == "quarantine.transaction" and "trans_id" in item["key"]
    assert quarantine.list_quarantine(conn, status="open")["total"] == 5
    discarded = quarantine.list_quarantine(conn, status="discarded")["items"]
    assert len(discarded) == 1 and discarded[0]["resolved_run_id"] is not None
    t02 = quarantine.list_quarantine(conn, rule_id=f"{P1}.T02")
    assert t02["total"] == 3 and {i["reason"] for i in t02["items"]} == {"NEGATIVE_AMOUNT"}
    assert quarantine.list_quarantine(conn, pipeline_id=P2)["total"] == 0
    paged = quarantine.list_quarantine(conn, page=2, page_size=4)
    assert len(paged["items"]) == 2
    with pytest.raises(BadRequest):
        quarantine.list_quarantine(conn, status="closed")
    summary = quarantine.quarantine_summary(conn)["by_rule"]
    assert {s["rule_id"].rsplit(".", 1)[-1] for s in summary} == {"T02", "T03"}
    assert set(summary[0]) == {
        "pipeline_id",
        "entity",
        "rule_id",
        "open",
        "resolved",
        "discarded",
        "oldest_open_at",
    }


# --- backfills and schedules ------------------------------------------------------------------


def test_backfills(conn: psycopg.Connection, demo: DemoSummary) -> None:
    items = {b["backfill_id"]: b for b in backfills.list_backfills(conn)["items"]}
    assert set(items) == set(demo.backfills)
    partial = items[demo.backfills[0]]
    assert partial["status"] == "partial" and partial["dag_id"] == "e1_berka_daily"
    assert partial["counts"] == {
        "pending": 0,
        "running": 0,
        "succeeded": 4,
        "no_new_data": 1,
        "failed": 1,
    }
    running = items[demo.backfills[1]]
    assert running["status"] == "running" and running["counts"]["running"] == 1
    d = backfills.backfill_detail(conn, demo.backfills[0])
    assert len(d["intervals"]) == 6
    failed = [i for i in d["intervals"] if i["status"] == "failed"]
    assert len(failed) == 1 and failed[0]["return_code"] is None and failed[0]["error"]
    assert set(d["intervals"][0]) == {
        "interval_start",
        "interval_end",
        "status",
        "return_code",
        "attempts",
        "started_at",
        "finished_at",
        "duration_ms",
        "error",
    }
    with pytest.raises(NotFound):
        backfills.backfill_detail(conn, 999)


def test_missing_backfill_tables_mean_no_backfills(pg_dsn: str) -> None:
    migrate.upgrade(pg_dsn)
    with db.connect(pg_dsn) as conn:
        assert backfills.list_backfills(conn) == {"items": []}
        with pytest.raises(NotFound):
            backfills.backfill_detail(conn, 1)
        assert pipelines.list_pipelines(conn, ROOT) == {"items": []}
        assert runs.list_runs(conn)["total"] == 0
        assert quarantine.list_quarantine(conn)["items"] == []
        tiles = overview.overview(conn, ROOT)["tiles"]
        assert tiles["runs"] == 0 and tiles["open_quarantine"] == 0


def test_schedules() -> None:
    items = {d["dag_id"]: d for d in schedules.list_schedules(ROOT)["items"]}
    assert {"e1_berka_daily", "e1_cfpb_daily", "e1_fdic_weekly", "e1_gold_daily"} <= set(items)
    berka = items["e1_berka_daily"]
    assert berka["pipelines"] == [P1] and berka["schedule"] == "0 1 * * *"
    assert [t["task_id"] for t in berka["tasks"]] == ["replay_advance", "p1_engine"]
    assert berka["tasks"][1]["depends_on"] == ["replay_advance"]
    assert items["e1_gold_daily"]["schedule"] is None
    assert items["e1_gold_daily"]["schedule_assets"]
    assert schedules.schedule_for(ROOT, "unknown") is None


# --- read-only --------------------------------------------------------------------------------


def test_connections_are_read_only(conn: psycopg.Connection) -> None:
    with pytest.raises(psycopg.errors.ReadOnlySqlTransaction):
        conn.execute("UPDATE ctl.pipeline SET owner = 'x'")


def test_statement_timeout_is_set(demo: DemoSummary) -> None:
    with db.connect(demo.dsn) as conn:
        assert db.scalar(conn, "SHOW statement_timeout") == "10s"
        assert db.scalar(conn, "SHOW TimeZone") == "UTC"
