"""The workflow end to end on the Inspector demo database (offline profile: hash embeddings,
the evidence-echo LLM, the rule planner, Qdrant in memory)."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg
import pytest

from de_assist.analytics.runner import CatalogRecipeRunner
from de_assist.data.executor import CatalogQueryRunner
from de_assist.db.store import AnalysisFilters
from de_assist.retrieval.search import DocIndex
from de_assist.types import QueryResult
from de_core.inspect.demo import DemoSummary
from de_core.inspect.errors import NotFound
from tests.assist.graph.fixtures import P1, EmptyDocs, make_assistant

pytestmark = pytest.mark.db

NODES = {"condense", "plan", "gather", "analyse", "answer", "check"}


def _scalar(dsn: str, query: str, params: Any = None) -> Any:
    with psycopg.connect(dsn) as conn:
        row = conn.execute(query, params).fetchone()
    return None if row is None else row[0]


async def test_reliability_question_end_to_end(demo_db: DemoSummary, doc_index: DocIndex) -> None:
    a, llm = make_assistant(demo_db.dsn, doc_index)
    rec = await a.ask("How reliable was P1 run in the last 9 days?")

    assert rec.status in ("answered", "flagged")
    assert rec.answer["text"] and rec.answer["claims"]
    assert len(llm.prompts) == 1  # one answer call; condense and plan need no model offline
    kinds = [s.kind for s in rec.sources]
    assert kinds[:2] == ["query", "mart"] and "doc" in kinds
    d1, m1 = rec.source("D1"), rec.source("M1")
    assert (d1.name, m1.name) == ("run_list", "run_reliability_daily")
    assert d1.params["pipeline_id"] == P1 and d1.params["days"] == 9
    assert d1.params["since"] and d1.params["until"]  # the window actually read
    assert d1.rows and d1.columns and d1.columns[0] == "run_id"
    assert set(demo_db.p1_runs) & {r[0] for r in d1.rows}
    for s in (d1, m1):  # every D / M source carries its AsOf
        assert s.analysed_at.tzinfo is not None
        assert s.data_as_of is not None and s.run_ids
    assert m1.recipe_run_id is not None and m1.params["days"] == 9
    doc = next(s for s in rec.sources if s.kind == "doc")
    assert doc.doc_key and doc.doc_version and doc.text and doc.data_as_of is None

    # analysis-level stamps come from the evidence
    assert rec.data_as_of_min is not None and rec.data_as_of_max is not None
    assert rec.data_as_of_min <= rec.data_as_of_max
    assert rec.run_ids and set(d1.run_ids) <= set(rec.run_ids)
    assert rec.requested_as_of is None and rec.rerun_of is None
    assert rec.model == "evidence-echo" and rec.prompt_version == "answer.v1"
    assert rec.config_hash == a.config.config_hash()
    assert rec.latency_ms is not None and rec.latency_ms >= 0
    assert rec.plan[0] == {
        "kind": "query",
        "name": "run_list",
        "params": {"days": 9, "pipeline_id": P1},
        "reason": "raw rows for reliability",
    }

    # checks and trace
    assert rec.checks["planner"] == "rules" and rec.checks["step_errors"] == []
    assert rec.checks["figures_ok"] in (True, False)
    assert {"label": "M1", "kind": "mart", "reused": False} in rec.checks["evidence"]
    trace = rec.trace
    assert trace is not None
    assert set(trace["timings_ms"]) == NODES
    assert trace["evidence"][0]["as_of"]["run_ids"]
    assert trace["contract"]["prompt_sha256"]
    assert trace["retrieval"]["searches"][0]["stages"]
    assert trace["planner"]["planner"] == "rules"

    # the recipe run is linked both ways
    assert (
        _scalar(
            demo_db.dsn,
            "SELECT analysis_id::text FROM assist.recipe_run WHERE recipe_run_id = %s",
            (m1.recipe_run_id,),
        )
        == rec.analysis_id
    )
    assert (
        _scalar(
            demo_db.dsn,
            "SELECT triggered_by FROM assist.recipe_run WHERE recipe_run_id = %s",
            (m1.recipe_run_id,),
        )
        == "agent"
    )

    # stored: what get() reads back is what ask() returned
    again = a.store.get(rec.analysis_id)
    assert again.as_dict() == rec.as_dict()
    conv = a.store.conversation(rec.conversation_id or "")
    assert [m["role"] for m in conv["messages"]] == ["user", "assistant"]
    assert conv["messages"][1]["analysis_id"] == rec.analysis_id

    # the same question again reuses the recipe result (same fingerprint)
    second = await a.ask("How reliable was P1 run in the last 9 days?")
    assert {"label": "M1", "kind": "mart", "reused": True} in second.checks["evidence"]
    assert second.source("M1").recipe_run_id == m1.recipe_run_id
    assert (
        _scalar(  # a reused run keeps the analysis that ran it
            demo_db.dsn,
            "SELECT analysis_id::text FROM assist.recipe_run WHERE recipe_run_id = %s",
            (m1.recipe_run_id,),
        )
        == rec.analysis_id
    )


async def test_recipe_runs_off_uses_the_stored_result_or_skips(
    demo_db: DemoSummary, doc_index: DocIndex
) -> None:
    a, _ = make_assistant(demo_db.dsn, doc_index)
    first = await a.ask("How reliable was P1 run in the last 12 days?")  # stores a result
    before = _scalar(demo_db.dsn, "SELECT count(*) FROM assist.recipe_run")

    stored = await a.ask("How reliable was P1 run in the last 12 days?", allow_recipe_runs=False)
    assert stored.source("M1").recipe_run_id == first.source("M1").recipe_run_id
    assert {"label": "M1", "kind": "mart", "reused": True} in stored.checks["evidence"]

    none = await a.ask("How reliable was P1 run in the last 13 days?", allow_recipe_runs=False)
    assert [s.kind for s in none.sources].count("mart") == 0
    assert none.checks["skipped_steps"] == [
        {
            "kind": "recipe",
            "name": "run_reliability_daily",
            "reason": "recipe runs are off and no stored result has these params",
        }
    ]
    assert none.source("D1").name == "run_list"
    assert _scalar(demo_db.dsn, "SELECT count(*) FROM assist.recipe_run") == before


async def test_as_of_reaches_every_query_and_recipe(
    demo_db: DemoSummary, doc_index: DocIndex
) -> None:
    a, llm = make_assistant(demo_db.dsn, doc_index)
    as_of = datetime.now(UTC) - timedelta(days=2)
    rec = await a.ask("How reliable was P1 run this week?", as_of=as_of)
    assert rec.requested_as_of == as_of
    d1, m1 = rec.source("D1"), rec.source("M1")
    assert datetime.fromisoformat(d1.params["as_of"]) == as_of
    assert datetime.fromisoformat(m1.params["as_of"]) == as_of
    assert datetime.fromisoformat(d1.params["until"]) == as_of  # the window ends at as_of
    assert all(
        datetime.fromisoformat(r[d1.columns.index("started_at")]) <= as_of  # type: ignore[union-attr]
        for r in d1.rows or []
    )
    assert "Asked as of:" in llm.prompts[0]
    assert rec.plan[0]["params"] == {"days": 7, "pipeline_id": P1}  # the plan stays as planned


async def test_no_evidence_saves_no_answer_without_an_llm_call(demo_db: DemoSummary) -> None:
    a, llm = make_assistant(demo_db.dsn, EmptyDocs())
    rec = await a.ask("Tell me about zebras")
    assert rec.status == "no_answer"
    assert llm.prompts == []
    assert rec.sources == ()
    assert rec.plan == [
        {
            "kind": "docs",
            "name": "Tell me about zebras",
            "params": {},
            "reason": "what the docs say",
        }
    ]
    assert rec.checks["reason"] == "no_evidence"
    assert rec.model is None and rec.tokens_in == 0
    assert rec.trace is not None and "answer" not in rec.trace["timings_ms"]
    assert rec.data_as_of_min is None


async def test_rerun_replays_the_plan_and_compare_diffs(
    demo_db: DemoSummary, doc_index: DocIndex
) -> None:
    a, _ = make_assistant(demo_db.dsn, doc_index)
    first = await a.ask("How reliable was P1 run in the last 10 days?")
    again = await a.rerun(first.analysis_id)
    assert again.rerun_of == first.analysis_id
    assert again.conversation_id is None
    assert again.plan == first.plan
    assert again.checks["planner"] == "replay"
    assert a.store.get(first.analysis_id).reruns == (again.analysis_id,)
    assert again.source("D1").params["until"] >= first.source("D1").params["until"]

    diff = a.compare(first.analysis_id, again.analysis_id)
    assert diff["a"]["analysis_id"] == first.analysis_id
    assert diff["b"]["rerun_of"] == first.analysis_id
    by_label = {s["label_a"]: s for s in diff["sources"]}
    assert by_label["D1"]["match"] == "both" and by_label["D1"]["label_b"] == "D1"
    assert by_label["D1"]["diff"]["key"] == ["run_id"]
    assert by_label["M1"]["diff"]["key"] == ["pipeline_id", "day"]
    assert by_label["M1"]["recipe_run_id"]["a"] == by_label["M1"]["recipe_run_id"]["b"]
    assert by_label["D1"]["data_as_of"]["changed"] is False
    assert diff["summary"]["sources"] == len(first.sources)

    with pytest.raises(NotFound):
        await a.rerun("00000000-0000-0000-0000-000000000000")


async def test_follow_up_continues_the_conversation(
    demo_db: DemoSummary, doc_index: DocIndex
) -> None:
    a, llm = make_assistant(demo_db.dsn, doc_index)
    first = await a.ask("How reliable was P1 run this week?")
    cid = first.conversation_id
    assert cid is not None
    follow = await a.ask("And quarantined rows by rule?", conversation_id=cid)
    assert follow.conversation_id == cid
    assert follow.source("D1").name == "quarantine_by_rule"
    assert "<conversation" in llm.prompts[-1]  # the answer model sees the earlier turns
    conv = a.store.conversation(cid)
    assert [m["seq"] for m in conv["messages"]] == [1, 2, 3, 4]
    assert conv["messages"][3]["analysis_id"] == follow.analysis_id
    with pytest.raises(NotFound):
        await a.ask("again?", conversation_id="00000000-0000-0000-0000-000000000000")
    with pytest.raises(ValueError):
        await a.ask("   ")


async def test_a_failing_step_is_recorded_and_the_rest_answers(
    demo_db: DemoSummary, doc_index: DocIndex
) -> None:
    class Flaky(CatalogQueryRunner):
        def run(self, name: str, params: Mapping[str, Any]) -> QueryResult:
            if name == "run_list":
                raise ConnectionError("replica gone")
            return super().run(name, params)

    dsn = demo_db.dsn
    a, _ = make_assistant(
        dsn,
        doc_index,
        query_runner=Flaky(dsn),
        recipe_runner=CatalogRecipeRunner(CatalogQueryRunner(dsn), dsn),
    )
    rec = await a.ask("How reliable was P1 run in the last 9 days?")
    assert rec.status in ("answered", "flagged")
    assert rec.sources[0].kind == "mart"  # D1 failed, M1 is the first source
    errors = rec.checks["step_errors"]
    assert (errors[0]["node"], errors[0]["step"]) == ("gather", "query:run_list")
    assert "replica gone" in errors[0]["error"]
    assert rec.error is None  # a step error is not an analysis error


async def test_store_list_filters(demo_db: DemoSummary, doc_index: DocIndex) -> None:
    a, _ = make_assistant(demo_db.dsn, doc_index)
    rec = await a.ask("How reliable was P1 run in the last 8 days? zebra-filter-check")
    store = a.store
    run_id = rec.source("D1").run_ids[0]

    def ids(**kw: Any) -> list[str]:
        page = store.list_analyses(AnalysisFilters(**kw), page_size=200)
        return [i["analysis_id"] for i in page["items"]]

    assert ids(q="zebra-filter") == [rec.analysis_id]
    assert ids(q="ZEBRA-FILTER-CHECK") == [rec.analysis_id]
    assert rec.analysis_id in ids(run_id=run_id)
    assert rec.analysis_id not in ids(run_id=987654321)
    assert rec.analysis_id in ids(status=rec.status)
    assert rec.analysis_id not in ids(status="error")
    assert rec.analysis_id in ids(pipeline_id=P1)
    assert rec.analysis_id not in ids(pipeline_id="e1_p2_fdic")
    assert rec.analysis_id in ids(
        analysed_from=rec.analysed_at - timedelta(seconds=1),
        analysed_before=rec.analysed_at + timedelta(seconds=1),
    )
    assert rec.analysis_id not in ids(analysed_from=rec.analysed_at + timedelta(seconds=1))
    assert rec.analysis_id not in ids(analysed_before=rec.analysed_at)
    assert ids(q="100%_not_a_wildcard") == []

    page = store.list_analyses(AnalysisFilters(q="zebra-filter"))
    item = page["items"][0]
    assert page["total"] == 1 and page["page"] == 1 and page["page_size"] == 50
    assert item["question"].endswith("zebra-filter-check")
    assert item["source_count"] == len(rec.sources)
    assert item["data_as_of_max"] is not None and item["analysed_at"]

    p1 = store.list_analyses(page=1, page_size=1)
    p2 = store.list_analyses(page=2, page_size=1)
    assert p1["total"] >= 2 and p1["items"] != p2["items"]
