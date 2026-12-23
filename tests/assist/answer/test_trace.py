"""The trace document (SPEC 7.5)."""

from __future__ import annotations

import json
from datetime import UTC, datetime

from de_assist.answer.conversation import condense
from de_assist.answer.engine import AnswerEngine
from de_assist.answer.trace import build_trace, from_json, prompt_check, to_json
from de_assist.types import PlanStep, Turn

from .conftest import NOW, ScriptedLLM, evidence

ANSWERED = {
    "status": "answered",
    "answer": "P1 had 4 runs [M1].",
    "claims": [{"text": "P1 had 4 runs", "sources": ["M1"]}],
}


async def _full_trace() -> dict:  # type: ignore[type-arg]
    llm = ScriptedLLM(replies=[{"question": "How many runs did P1 have?"}, ANSWERED])
    c = await condense(llm, [Turn("user", "Tell me about P1"), Turn("assistant", "ok")], "runs?")
    ev = evidence()
    ans, gen = await AnswerEngine(llm).answer_with_trace(c.question, ev)
    return build_trace(
        question="runs?",
        condensed=c,
        plan=[PlanStep("recipe", "run_reliability_daily", {"days": 30}, "rate")],
        plan_problems=["step 2: unknown kind 'sql'"],
        evidence=ev,
        retrieval={"S1": {"dense": [["c1", 0.8]], "sparse": [], "fused": [["c1", 0.03]]}},
        generation=gen,
        answer=ans,
        timings_ms={"plan": 3.5, "answer": 12},
        recorded_at=NOW,
        requested_as_of=datetime(2026, 12, 18, tzinfo=UTC),
    )


async def test_trace_has_every_block() -> None:
    t = await _full_trace()
    assert t["trace_schema"] == 1 and t["recorded_at"] == "2026-12-22T09:00:00+00:00"
    assert t["query"]["question"] == "runs?"
    assert t["query"]["standalone_question"] == "How many runs did P1 have?"
    assert t["query"]["requested_as_of"] == "2026-12-18T00:00:00+00:00"
    assert t["plan"]["steps"][0] == {
        "kind": "recipe",
        "name": "run_reliability_daily",
        "params": {"days": 30},
        "reason": "rate",
    }
    d1, m1, s1 = t["evidence"]
    assert d1["as_of"] == {
        "analysed_at": "2026-12-22T09:00:00+00:00",
        "data_as_of": "2026-12-22T06:00:00+00:00",
        "business_as_of": None,
        "run_ids": [101, 102, 103],
    }
    assert d1["rows"][0] == [101, "P1", "succeeded", 12.5] and d1["sql_sha256"] == "a" * 64
    assert m1["recipe_run_id"] == 9 and m1["reused"] is True
    assert s1["doc_key"] == "docs/e1/runbooks/p1.md" and s1["text"].startswith("The load")
    assert t["as_of"] == {
        "data_as_of_min": "2026-12-22T06:00:00+00:00",
        "data_as_of_max": "2026-12-22T06:00:00+00:00",
        "business_as_of_max": "2026-12-21T00:00:00+00:00",
        "run_ids": [101, 102, 103],
    }
    assert t["retrieval"]["S1"]["fused"] == [["c1", 0.03]]
    assert t["contract"]["prompt_version"] == "answer.v1"
    assert len(t["contract"]["prompt_sha256"]) == 64
    assert t["contract"]["raw_outputs"] == [json.dumps(ANSWERED)]
    assert t["verification"]["citations"]["used_labels"] == ["M1"]
    assert t["verification"]["figures"][0]["found_in"] == {
        "label": "M1",
        "row": 0,
        "column": "runs",
    }
    assert t["answer"]["status"] == "answered"
    assert t["usage"]["tokens_in"] == 120 and t["usage"]["cost_usd"] == 0.0012
    assert t["timings_ms"] == {"plan": 3.5, "answer": 12.0}
    assert prompt_check(t) == "match"


async def test_trace_json_round_trips() -> None:
    t = await _full_trace()
    text = to_json(t)
    assert from_json(text) == t
    assert to_json(from_json(text)) == text


async def test_tampered_prompt_is_a_mismatch() -> None:
    t = await _full_trace()
    t["contract"]["user"] += " "
    assert prompt_check(t) == "mismatch"


def test_minimal_trace_omits_unrecorded_blocks() -> None:
    t = build_trace(question="q")
    assert "contract" not in t and "answer" not in t and "retrieval" not in t
    assert "recorded_at" not in t
    assert t["evidence"] == [] and t["plan"] == {"steps": [], "problems": []}
    assert prompt_check(t) == "not recorded"
    assert from_json(to_json(t)) == t


def test_rows_are_capped_and_nan_is_null() -> None:
    from de_assist.types import label_evidence

    from .conftest import query

    q = query(rows=[(i, "P1", "succeeded", float("nan")) for i in range(5)])
    t = build_trace(question="q", evidence=label_evidence([q]), max_rows=2)
    (e,) = t["evidence"]
    assert e["rows_kept"] == 2 and e["row_count"] == 5 and e["rows"][0][3] is None
    to_json(t)
