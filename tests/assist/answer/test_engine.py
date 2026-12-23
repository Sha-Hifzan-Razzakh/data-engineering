"""AnswerEngine with a scripted fake LLM (SPEC 7)."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from de_assist.answer.engine import AnswerEngine
from de_assist.answer.prompts import NO_ANSWER_MESSAGE
from de_assist.answer.usage import estimate_tokens
from de_assist.types import Answerer, Turn

from .conftest import ScriptedLLM, evidence

ANSWERED = {
    "status": "answered",
    "answer": "P1 succeeded 91.67% of the time as of 2026-12-22 06:00 UTC [M1]; "
    "it retries 3 times [S1].",
    "claims": [
        {"text": "P1 succeeded 91.67% of the time on 2026-12-21", "sources": ["M1"]},
        {"text": "The load retries 3 times", "sources": ["S1"]},
    ],
}


def test_engine_is_an_answerer() -> None:
    engine: Answerer = AnswerEngine(ScriptedLLM())
    assert engine is not None


async def test_answered() -> None:
    llm = ScriptedLLM(replies=[ANSWERED])
    engine = AnswerEngine(llm)
    ans = await engine.answer("How reliable was P1?", evidence())
    assert ans.status == "answered"
    assert ans.used_labels == ("M1", "S1")
    assert [c.sources for c in ans.claims] == [("M1",), ("S1",)]
    assert all(c.issues == () for c in ans.claims)
    assert ans.model == "scripted-test" and ans.prompt_version == "answer.v1"
    assert (ans.tokens_in, ans.tokens_out, ans.cost_usd) == (120, 30, 0.0012)
    assert ans.latency_ms >= 0
    assert ans.checks["figures_ok"] is True
    assert {f["norm"] for f in ans.checks["figures"]} == {"91.67%", "3"}
    assert ans.checks["citations"]["removed_labels"] == []
    assert ans.checks["tokens_estimated"] is False
    assert llm.calls == 1
    assert '<evidence label="M1" kind="mart"' in llm.prompts[0]
    trace = engine.last_trace
    assert trace is not None and trace.prompt is not None
    assert trace.raw_outputs and trace.prompt.version == "answer.v1"


async def test_partial_keeps_its_status() -> None:
    reply = {
        "status": "partial",
        "answer": "P1 had 4 runs on 2026-12-21 [M1]; the evidence does not cover P2.",
        "claims": [{"text": "P1 had 4 runs on 2026-12-21", "sources": ["M1"]}],
    }
    ans = await AnswerEngine(ScriptedLLM(replies=[reply])).answer("P1 and P2?", evidence())
    assert ans.status == "partial" and ans.used_labels == ("M1",)


async def test_no_evidence_means_no_llm_call() -> None:
    llm = ScriptedLLM(replies=[ANSWERED])
    engine = AnswerEngine(llm)
    ans = await engine.answer("How reliable was P1?", [])
    assert (ans.status, ans.text) == ("no_answer", NO_ANSWER_MESSAGE)
    assert ans.checks["reason"] == "no_evidence"
    assert llm.calls == 0 and ans.tokens_in == 0
    assert engine.last_trace is not None and engine.last_trace.skipped == "no_evidence"


async def test_model_no_answer() -> None:
    llm = ScriptedLLM(replies=[{"status": "no_answer", "answer": "", "claims": []}])
    ans = await AnswerEngine(llm).answer("What is the CEO's name?", evidence())
    assert ans.status == "no_answer" and ans.claims == () and ans.used_labels == ()


async def test_invented_citations_downgrade_to_no_answer() -> None:
    reply = {
        "status": "answered",
        "answer": "Fine [D4].",
        "claims": [{"text": "Fine", "sources": ["D4"]}],
    }
    ans = await AnswerEngine(ScriptedLLM(replies=[reply])).answer("q", evidence())
    assert ans.status == "no_answer"
    assert ans.checks["citations"]["downgraded"] is True
    assert ans.checks["citations"]["removed_labels"] == ["D4"]


async def test_unsupported_figure_flags_the_answer() -> None:
    reply = {
        "status": "answered",
        "answer": "P1 succeeded 95% of the time [M1].",
        "claims": [{"text": "P1 succeeded 95% of the time", "sources": ["M1"]}],
    }
    ans = await AnswerEngine(ScriptedLLM(replies=[reply])).answer("q", evidence())
    assert ans.status == "flagged"
    assert ans.claims[0].issues == ("unsupported_figure:95%",)
    assert ans.checks["figures_ok"] is False
    assert ans.text == "P1 succeeded 95% of the time [M1]."


async def test_llm_error_is_an_error_answer() -> None:
    engine = AnswerEngine(ScriptedLLM(replies=[RuntimeError("upstream 503")]))
    ans = await engine.answer("q", evidence())
    assert ans.status == "error"
    assert "RuntimeError: upstream 503" in ans.checks["error"]
    assert engine.last_trace is not None and engine.last_trace.error is not None


async def test_bad_json_is_retried_once_then_error() -> None:
    llm = ScriptedLLM(replies=["not json", ANSWERED])
    ans = await AnswerEngine(llm).answer("q", evidence())
    assert ans.status == "answered" and ans.checks["attempts"] == 2
    assert (ans.tokens_in, ans.tokens_out) == (240, 60)
    llm = ScriptedLLM(replies=["not json", "still not"])
    ans = await AnswerEngine(llm).answer("q", evidence())
    assert ans.status == "error" and "AnswerFormatError" in ans.checks["error"]
    assert llm.calls == 2


async def test_tokens_are_estimated_without_provider_usage() -> None:
    llm = ScriptedLLM(replies=[ANSWERED], report_usage=False)
    engine = AnswerEngine(llm)
    ans = await engine.answer("q", evidence())
    trace = engine.last_trace
    assert trace is not None and trace.prompt is not None
    expected_in = estimate_tokens(trace.prompt.system) + estimate_tokens(trace.prompt.user)
    assert ans.tokens_in == expected_in > 0
    assert ans.tokens_out == estimate_tokens(trace.raw_outputs[0]) > 0
    assert ans.cost_usd == 0.0 and ans.checks["tokens_estimated"] is True


async def test_history_and_as_of_reach_the_prompt() -> None:
    llm = ScriptedLLM(replies=[ANSWERED])
    await AnswerEngine(llm).answer(
        "and before?",
        evidence(),
        history=[Turn("user", "How reliable was P1?")],
        as_of=datetime(2026, 12, 18, tzinfo=UTC),
    )
    assert "<conversation" in llm.prompts[0]
    assert "Asked as of: 2026-12-18T00:00:00Z" in llm.prompts[0]


async def test_json_mode_is_passed_when_asked() -> None:
    llm = ScriptedLLM(replies=[ANSWERED, ANSWERED])
    await AnswerEngine(llm).answer("q", evidence())
    assert "response_format" not in llm.call_kwargs[0]
    await AnswerEngine(llm, json_mode=True).answer("q", evidence())
    assert llm.call_kwargs[1]["response_format"] == {"type": "json_object"}


async def test_answer_with_trace_returns_its_own_trace() -> None:
    engine = AnswerEngine(ScriptedLLM(replies=[ANSWERED]), model_name="m-1", prompt_rows=1)
    ans, trace = await engine.answer_with_trace("q", evidence())
    assert ans.model == "m-1" and engine.last_trace is None
    assert trace.prompt is not None and "first 1 shown, 2 omitted" in trace.prompt.user


def test_unknown_prompt_version_fails_at_construction() -> None:
    with pytest.raises(KeyError):
        AnswerEngine(ScriptedLLM(), prompt_version="answer.v99")


def test_json_mode_auto_detects_openai_style_clients() -> None:
    openai_like = pytest.importorskip("llama_index.llms.openai_like")
    plain = openai_like.OpenAILike(model="m", api_key="k", api_base="http://llm.invalid/v1")
    assert AnswerEngine(plain).json_mode is True
    preset = openai_like.OpenAILike(
        model="m",
        api_key="k",
        api_base="http://llm.invalid/v1",
        additional_kwargs={"response_format": {"type": "json_object"}},
    )
    assert AnswerEngine(preset).json_mode is False
    assert AnswerEngine(ScriptedLLM()).json_mode is False
