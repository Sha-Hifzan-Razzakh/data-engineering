"""The sql step kind in the planners (SPEC 16.6): only when allowed, only as the fallback."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from de_assist.analytics.recipe import specs as recipe_specs
from de_assist.answer import prompts
from de_assist.data.catalog import catalog as query_catalog
from de_assist.graph.planner import SQL_OFF, LLMPlanner, RulePlanner, validate_steps
from de_assist.providers.llms import EvidenceEchoLLM
from de_assist.types import PlanStep

Q = query_catalog()
R = recipe_specs()
NOW = datetime(2026, 12, 22, 9, 0, tzinfo=UTC)
ODD = "How many entities does each pipeline load, by load type?"


def sql(name: str = ODD, **params: Any) -> PlanStep:
    return PlanStep("sql", name, params, "no named query fits")


def test_sql_steps_need_allow_sql() -> None:
    kept, problems = validate_steps([sql()], queries=Q, recipes=R)
    assert kept == [] and SQL_OFF in problems[0]
    kept, problems = validate_steps([sql()], queries=Q, recipes=R, allow_sql=True)
    assert kept == [sql()] and problems == []


def test_sql_is_only_the_fallback() -> None:
    steps = [PlanStep("query", "run_list", {}, ""), sql(), PlanStep("docs", "loads", {}, "")]
    kept, problems = validate_steps(steps, queries=Q, recipes=R, allow_sql=True)
    assert [s.kind for s in kept] == ["query", "docs"]
    assert any("only the fallback" in p for p in problems)
    with_docs = [sql(), PlanStep("docs", "loads", {}, "")]
    kept, _ = validate_steps(with_docs, queries=Q, recipes=R, allow_sql=True)
    assert [s.kind for s in kept] == ["sql", "docs"]


def test_sql_step_params_and_count() -> None:
    kept, problems = validate_steps(
        [sql(top_k=3), sql(""), sql(sql=5), sql(sql="SELECT 1", as_of="2026-12-18T00:00:00Z")],
        queries=Q,
        recipes=R,
        allow_sql=True,
    )
    assert len(kept) == 1 and kept[0].params["sql"] == "SELECT 1"
    assert "unknown params ['top_k']" in problems[0]
    assert "empty question" in problems[1] and "sql must be text" in problems[2]
    kept, problems = validate_steps(
        [sql(), sql("another question")], queries=Q, recipes=R, allow_sql=True
    )
    assert len(kept) == 1 and "only one model-written SQL step" in problems[0]


def test_the_rule_planner_never_plans_sql_without_its_test_hook() -> None:
    out = RulePlanner().plan_steps(ODD, queries=Q, recipes=R, allow_sql=True)
    assert [s.kind for s in out.steps] == ["docs"]
    hooked = RulePlanner(sql_hook=lambda q: True)
    out = hooked.plan_steps(ODD, queries=Q, recipes=R, allow_sql=True)
    assert [s.kind for s in out.steps] == ["sql", "docs"] and out.steps[0].name == ODD
    # the hook needs SQL allowed, and never fires when a topic matched
    assert [s.kind for s in hooked.plan_steps(ODD, queries=Q, recipes=R).steps] == ["docs"]
    topical = hooked.plan_steps("How reliable was P1?", queries=Q, recipes=R, allow_sql=True)
    assert "sql" not in [s.kind for s in topical.steps]


async def test_the_llm_planner_offers_sql_only_with_plan_v2() -> None:
    forced = {"steps": [{"kind": "sql", "name": ODD, "params": {}, "reason": "count by type"}]}
    llm = EvidenceEchoLLM(forced=forced)
    planner = LLMPlanner(llm, clock=lambda: NOW, fallback=RulePlanner())
    out = await planner.plan_with_trace(ODD, queries=Q, recipes=R, allow_sql=True)
    assert out.planner == "llm" and out.prompt_version == "plan.v2"
    assert [(s.kind, s.name) for s in out.steps] == [("sql", ODD)]
    assert '"sql"' in llm.prompts[-1] and "last resort" in llm.prompts[-1]
    # off: plan.v1, the step dropped, the rules plan instead
    off = await planner.plan_with_trace(ODD, queries=Q, recipes=R)
    assert off.prompt_version == "plan.v1" and off.planner == "llm>rules"
    assert any(SQL_OFF in p for p in off.problems)
    assert "sql" not in [s.kind for s in off.steps]


def test_plan_v2_keeps_v1_and_parse_plan_takes_sql() -> None:
    v1, v2 = prompts.get("plan.v1"), prompts.get("plan.v2")
    assert v2.user == v1.user and '"sql"' in v2.system and '"sql"' not in v1.system
    steps, problems = prompts.parse_plan(
        '{"steps": [{"kind": "sql", "name": "q", "params": {}}, {"kind": "magic", "name": "x"}]}'
    )
    assert [s.kind for s in steps] == ["sql"] and "unknown kind" in problems[0]
