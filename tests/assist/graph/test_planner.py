"""Planners: the rule planner's steps, step validation, the LLM planner and its fallback."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import pytest

from de_assist.analytics.recipe import specs as recipe_specs
from de_assist.data.catalog import catalog as query_catalog
from de_assist.graph.planner import (
    LLMPlanner,
    RulePlanner,
    question_days,
    question_pipeline,
    validate_steps,
)
from de_assist.providers.llms import EvidenceEchoLLM
from de_assist.types import PlanStep

Q = query_catalog()
R = recipe_specs()
NOW = datetime(2026, 12, 22, 9, 0, tzinfo=UTC)
P1 = "e1_p1_core_banking"


def _names(steps: list[PlanStep]) -> list[tuple[str, str]]:
    return [(s.kind, s.name) for s in steps]


# --- rules -------------------------------------------------------------------------------------


def test_rule_planner_reliability_question_gets_raw_and_processed_rows() -> None:
    out = RulePlanner().plan_steps("How reliable was P1 this week?", queries=Q, recipes=R)
    assert out.planner == "rules" and out.problems == []
    assert _names(out.steps) == [
        ("query", "run_list"),
        ("recipe", "run_reliability_daily"),
        ("docs", "How reliable was P1 this week?"),
    ]
    assert out.steps[0].params == {"pipeline_id": P1, "days": 7}
    assert out.steps[1].params == {"pipeline_id": P1, "days": 7}
    assert out.steps[2].params == {}


def test_rule_planner_business_topics_take_no_pipeline_and_docs_only_when_asked() -> None:
    out = RulePlanner().plan_steps(
        "Complaints per product for P1 in the last 90 days", queries=Q, recipes=R
    )
    assert _names(out.steps) == [("query", "complaint_month"), ("recipe", "complaint_trend")]
    # complaint_month takes days (ignored by gold queries); the recipe takes neither
    assert out.steps[0].params == {"days": 90}
    assert out.steps[1].params == {}


def test_rule_planner_without_a_topic_searches_the_docs() -> None:
    out = RulePlanner().plan_steps("Tell me about zebras", queries=Q, recipes=R)
    assert _names(out.steps) == [("docs", "Tell me about zebras")]


def test_rule_planner_caps_steps_and_keeps_the_doc_search() -> None:
    q = "Why did runs fail, quarantine rows, lag behind the SLA and mismatch reconciliation?"
    out = RulePlanner(max_steps=4).plan_steps(q, queries=Q, recipes=R)
    assert len(out.steps) == 4
    assert out.steps[-1].kind == "docs"
    assert out.steps[0].name == "failed_steps"


@pytest.mark.parametrize(
    ("question", "days"),
    [
        ("runs in the last 14 days", 14),
        ("failures today", 1),
        ("this week", 7),
        ("past month", 30),
        ("last 9999 days", 366),
        ("ever", None),
    ],
)
def test_question_days(question: str, days: int | None) -> None:
    assert question_days(question) == days


@pytest.mark.parametrize(
    ("question", "pipeline"),
    [
        ("how did P1 do", P1),
        ("is e1_p2_fdic late", "e1_p2_fdic"),
        ("P5 precision", "e1_p5_counterparty_match"),
        ("P2 runs", None),  # three P2 pipelines: no single id
        ("P10 runs", None),
    ],
)
def test_question_pipeline(question: str, pipeline: str | None) -> None:
    assert question_pipeline(question) == pipeline


# --- validation --------------------------------------------------------------------------------


def test_validate_steps_drops_invalid_steps_with_reasons() -> None:
    steps = [
        PlanStep("query", "run_list", {"days": 3}),
        PlanStep("query", "no_such_query"),
        PlanStep("query", "run_list", {"colour": "red"}),
        PlanStep("query", "run_list", {"days": 0}),
        PlanStep("query", "run_list", {"since": "2026-12-10", "until": "2026-12-01"}),
        PlanStep("recipe", "no_such_recipe"),
        PlanStep("recipe", "run_reliability_daily", {"days": "many"}),
        PlanStep("recipe", "run_reliability_daily", {"days": 14}),
        PlanStep("docs", "backfill runbook", {"top_k": 50}),
        PlanStep("docs", "backfill runbook", {"source_kinds": ["poems"]}),
        PlanStep("docs", "backfill runbook", {"rank": 1}),
        PlanStep("docs", "   "),
        PlanStep("docs", "backfill runbook", {"top_k": 3, "source_kinds": ["runbook"]}),
        PlanStep("query", "run_list", {"days": 3}),
        PlanStep("sql", "select 1"),  # model-written SQL, off unless allow_sql
    ]
    kept, problems = validate_steps(steps, queries=Q, recipes=R, max_steps=6)
    assert _names(kept) == [
        ("query", "run_list"),
        ("recipe", "run_reliability_daily"),
        ("docs", "backfill runbook"),
    ]
    assert len(problems) == 12
    joined = "\n".join(problems)
    for expected in (
        "step 1 (query 'no_such_query'): unknown query",
        "step 2 (query 'run_list'): bad params",
        "colour",
        "step 3 (query 'run_list'): bad params",
        "since must not be after until",
        "step 5 (recipe 'no_such_recipe'): unknown recipe",
        "step 6 (recipe 'run_reliability_daily'): bad params",
        "top_k must be an integer from 1 to 20",
        "source_kinds must be a list",
        "unknown params ['rank']",
        "step 11 (docs '   '): empty search text",
        "step 13 (query 'run_list'): duplicate of an earlier step",
        "step 14 (sql 'select 1'): model-written SQL is off",
    ):
        assert expected in joined


def test_validate_steps_respects_max_steps_and_keeps_params_json_safe() -> None:
    steps = [PlanStep("query", "run_list", {"days": d}) for d in range(1, 5)]
    steps.append(PlanStep("query", "run_list", {"as_of": NOW}))
    kept, problems = validate_steps(steps, queries=Q, recipes=R, max_steps=2)
    assert len(kept) == 2 and len(problems) == 3
    assert all("more than 2 steps" in p for p in problems)
    kept, _ = validate_steps(steps[4:], queries=Q, recipes=R)
    assert kept[0].params == {"as_of": NOW.isoformat()}


def test_validate_steps_checks_other_catalogs_by_schema() -> None:
    """A runner with its own catalog (not the built-in one): unknown param names are refused."""
    from de_assist.types import QuerySpec

    spec = QuerySpec(
        "custom", "a test query", {"properties": {"x": {"type": "integer"}}}, ("x",), (), "row"
    )
    kept, problems = validate_steps(
        [PlanStep("query", "custom", {"x": 1}), PlanStep("query", "custom", {"y": 1})],
        queries=[spec],
        recipes=[],
    )
    assert _names(kept) == [("query", "custom")]
    assert problems == ["step 1 (query 'custom'): unknown params ['y']"]


# --- LLM ---------------------------------------------------------------------------------------


def _planner(forced: Any, **kw: Any) -> tuple[LLMPlanner, EvidenceEchoLLM]:
    llm = EvidenceEchoLLM(forced=forced)
    return LLMPlanner(llm, clock=lambda: NOW, **kw), llm


async def test_llm_planner_keeps_valid_steps_and_reports_the_rest() -> None:
    planner, llm = _planner(
        {
            "steps": [
                {
                    "kind": "query",
                    "name": "failed_steps",
                    "params": {"pipeline_id": P1, "days": 3},
                    "reason": "what failed",
                },
                {"kind": "recipe", "name": "made_up", "params": {}, "reason": "?"},
                {"kind": "query", "name": "run_list", "params": {"limit": 0}},
                {"kind": "docs", "name": "replay runbook", "params": {}},
            ]
        },
        fallback=RulePlanner(),
    )
    out = await planner.plan_with_trace("why did P1 fail?", queries=Q, recipes=R)
    assert out.planner == "llm" and out.error is None
    assert _names(out.steps) == [("query", "failed_steps"), ("docs", "replay runbook")]
    assert out.steps[0].reason == "what failed"
    assert any("unknown recipe 'made_up'" in p for p in out.problems)
    assert any("step 2 (query 'run_list'): bad params" in p for p in out.problems)
    assert out.prompt_version == "plan.v1" and out.prompt_sha256
    prompt = llm.prompts[0]
    assert "run_reliability_daily" in prompt and "failed_steps" in prompt
    assert "2026-12-22T09:00:00Z" in prompt  # the planner's clock, not the wall clock
    assert out.usage.tokens_in > 0
    assert await planner.plan("why did P1 fail?", queries=Q, recipes=R) == out.steps


@pytest.mark.parametrize(
    "forced",
    [
        "this is not JSON",
        {"steps": [{"kind": "query", "name": "nope"}]},
        {"steps": []},
    ],
)
async def test_llm_planner_falls_back_to_rules(forced: Any) -> None:
    planner, _ = _planner(forced, fallback=RulePlanner())
    out = await planner.plan_with_trace("How reliable was P1 this week?", queries=Q, recipes=R)
    assert out.planner == "llm>rules"
    assert out.error
    assert _names(out.steps)[:2] == [("query", "run_list"), ("recipe", "run_reliability_daily")]


async def test_llm_planner_without_fallback_returns_nothing() -> None:
    planner, _ = _planner("not JSON", fallback=None)
    out = await planner.plan_with_trace("How reliable was P1?", queries=Q, recipes=R)
    assert out.planner == "llm" and out.steps == [] and out.error


async def test_llm_planner_survives_a_failing_model() -> None:
    class Broken(EvidenceEchoLLM):
        def _answer(self, prompt: str) -> str:
            raise ConnectionError("provider down")

    planner = LLMPlanner(Broken(), fallback=RulePlanner(), clock=lambda: NOW)
    out = await planner.plan_with_trace("quarantine by rule", queries=Q, recipes=R)
    assert out.planner == "llm>rules"
    assert out.error is not None and "provider down" in out.error
    assert ("query", "quarantine_by_rule") in _names(out.steps)


def test_llm_planner_refuses_an_unknown_prompt_version() -> None:
    with pytest.raises(KeyError):
        LLMPlanner(EvidenceEchoLLM(), prompt_version="plan.v99")
