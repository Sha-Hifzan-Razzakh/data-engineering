"""Model-written SQL in the workflow (SPEC 16.6), on the demo database, offline profile.

The rule planner never plans SQL; these tests use its test hook (``sql_hook``) and the scripted
SQL writer, so the step runs exactly as an LLM-planned one would.
"""

from __future__ import annotations

from typing import Any

import pytest

from de_assist.config import AssistConfig
from de_assist.data.masking import MASK
from de_assist.graph.workflow import Assistant, SqlUnavailable
from de_assist.sql.generate import ScriptedSqlLLM, SqlWriter
from de_core.inspect.demo import DemoSummary
from tests.assist.graph.fixtures import EmptyDocs, config, make_assistant

pytestmark = pytest.mark.db

ODD = "How many entities does each pipeline load, by load type?"
SQL = (
    "SELECT pipeline_id, load_type, count(*) AS entities FROM ctl.pipeline_entity "
    "GROUP BY pipeline_id, load_type ORDER BY pipeline_id, load_type"
)


def on() -> AssistConfig:
    cfg = config()
    return cfg.model_copy(update={"sql": cfg.sql.model_copy(update={"enabled": True})})


def assistant(dsn: str, script: dict[str, Any] | None = None, **kw: Any) -> Assistant:
    cfg = kw.pop("config", None) or on()
    writer = SqlWriter(ScriptedSqlLLM(script=script or {ODD: SQL}), config=cfg.sql)
    a, _ = make_assistant(
        dsn, EmptyDocs(), config=cfg, sql_writer=writer, sql_hook=lambda q: True, **kw
    )
    return a


async def test_a_question_no_named_query_fits_is_answered_from_model_written_sql(
    demo_db: DemoSummary,
) -> None:
    a = assistant(demo_db.dsn)
    assert a.sql_available
    rec = await a.ask(ODD)
    assert rec.status == "answered"
    assert [p["kind"] for p in rec.plan] == ["sql", "docs"]
    assert rec.plan[0]["params"]["sql"].startswith("SELECT")  # the plan keeps what ran
    d1 = rec.source("D1")
    assert d1.kind == "query" and d1.name == "free_sql"
    assert d1.params["question"] == ODD and d1.params["tables"] == ["ctl.pipeline_entity"]
    assert d1.params["sql"] == rec.plan[0]["params"]["sql"]
    assert d1.columns == ("pipeline_id", "load_type", "entities")
    assert ["e1_p1_core_banking", "watermark", 7] in (d1.rows or [])
    assert d1.analysed_at.tzinfo is not None and d1.data_as_of is not None
    assert rec.checks["evidence"][0] == {
        "label": "D1",
        "kind": "query",
        "reused": None,
        "generated": True,
    }
    # the answer model saw the block marked, with its SQL, under answer.v2
    assert rec.prompt_version == "answer.v2"
    trace = rec.trace or {}
    user = trace["contract"]["user"]
    assert '<evidence label="D1" kind="query" name="free_sql" generated="true">' in user
    assert "\nsql: SELECT pipeline_id" in user
    assert "model-written SQL" in trace["contract"]["system"]
    # the figure check reads its rows like any D item's
    assert rec.checks["figures_ok"] is True
    assert all(f["found_in"]["label"] == "D1" for f in rec.checks["figures"])
    # the trace keeps every attempt; usage counts the SQL model's tokens
    (run,) = trace["sql"]
    assert run["ran"] and run["attempts"][0]["valid"] and run["prompt_version"] == "sql.v1"
    assert trace["usage_total"]["tokens_in"] > rec.answer.get("tokens_in", 0)


async def test_a_rerun_replays_the_same_sql_and_compares(demo_db: DemoSummary) -> None:
    a = assistant(demo_db.dsn)
    rec = await a.ask(ODD)
    again = await a.rerun(rec.analysis_id)
    assert again.rerun_of == rec.analysis_id and again.status == "answered"
    assert again.source("D1").params["sql"] == rec.source("D1").params["sql"]
    assert (again.trace or {})["sql"][0]["replayed"] is True
    diff = a.compare(rec.analysis_id, again.analysis_id)
    assert diff["summary"]["sources"] == 1 and diff["sources"][0]["match"] == "both"
    assert diff["summary"]["rows_changed"] == 0


async def test_rejected_sql_is_a_skipped_step_not_a_crash(demo_db: DemoSummary) -> None:
    a = assistant(demo_db.dsn, {ODD: "SELECT * FROM silver.client"})
    rec = await a.ask(ODD)
    assert rec.status != "error"
    (skip,) = [s for s in rec.checks["skipped_steps"] if s["kind"] == "sql"]
    assert "rejected after 2 attempts" in skip["reason"] and "silver.client" in skip["reason"]
    assert not any(s.name == "free_sql" for s in rec.sources)
    assert len((rec.trace or {})["sql"][0]["attempts"]) == 2


async def test_a_database_error_after_the_repair_is_a_step_error(demo_db: DemoSummary) -> None:
    a = assistant(demo_db.dsn, {ODD: "SELECT nope FROM ctl.pipeline_entity"})
    rec = await a.ask(ODD)
    (err,) = rec.checks["step_errors"]
    assert err["node"] == "gather" and err["step"] == f"sql:{ODD}"
    assert "failed in the database after 2 attempts" in err["error"]
    assert rec.error is None  # a step error, not a node failure


async def test_a_repair_that_works_is_evidence(demo_db: DemoSummary) -> None:
    a = assistant(demo_db.dsn, {ODD: ["SELECT nope FROM ctl.pipeline_entity", SQL]})
    rec = await a.ask(ODD)
    assert rec.source("D1").name == "free_sql"
    attempts = (rec.trace or {})["sql"][0]["attempts"]
    assert "UndefinedColumn" in attempts[0]["error"] and attempts[1]["rows"] == 3


async def test_model_written_sql_is_masked_like_any_read(demo_db: DemoSummary) -> None:
    q = "List the clients with their natural key"
    a = assistant(
        demo_db.dsn, {q: "SELECT client_sk, client_id FROM gold.dim_client ORDER BY client_sk"}
    )
    rec = await a.ask(q)
    d1 = rec.source("D1")
    assert d1.params["masked"] == ["client_id"]
    assert all(row[1] in (MASK, None) for row in d1.rows or [])


async def test_allow_sql_false_or_sql_off_plans_no_sql(demo_db: DemoSummary) -> None:
    a = assistant(demo_db.dsn)
    rec = await a.ask(ODD, allow_sql=False)
    assert [p["kind"] for p in rec.plan] == ["docs"]
    off, _ = make_assistant(demo_db.dsn, EmptyDocs(), sql_hook=lambda q: True)
    assert not off.sql_available and off.sql_runner is None
    rec = await off.ask(ODD)
    assert "sql" not in [p["kind"] for p in rec.plan]
    with pytest.raises(SqlUnavailable, match="ASSIST_FREE_SQL"):
        await off.ask(ODD, allow_sql=True)


async def test_a_rerun_without_sql_skips_the_step(demo_db: DemoSummary) -> None:
    rec = await assistant(demo_db.dsn).ask(ODD)
    off, _ = make_assistant(demo_db.dsn, EmptyDocs())
    again = await off.rerun(rec.analysis_id)
    (skip,) = [s for s in again.checks["skipped_steps"] if s["kind"] == "sql"]
    assert skip["reason"] == "model-written SQL is off"


async def test_as_of_reaches_the_sql_model_and_the_stamp(demo_db: DemoSummary) -> None:
    from datetime import UTC, datetime

    at = datetime(2026, 1, 1, tzinfo=UTC)  # before every demo run
    llm = ScriptedSqlLLM(script={ODD: SQL})
    cfg = on()
    a, _ = make_assistant(
        demo_db.dsn,
        EmptyDocs(),
        config=cfg,
        sql_writer=SqlWriter(llm, config=cfg.sql),
        sql_hook=lambda q: True,
    )
    rec = await a.ask(ODD, as_of=at)
    assert "asked as of 2026-01-01T00:00:00Z" in llm.prompts[0]
    d1 = rec.source("D1")
    assert d1.params["as_of"] == at.isoformat()
    assert d1.data_as_of is None  # nothing ended before as_of
