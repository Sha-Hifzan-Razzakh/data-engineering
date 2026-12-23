"""The answer engine (SPEC 7): labelled evidence in, a checked, cited answer out.

Ported from policy-intel ``generation/query_engine.py`` (``_generate`` and its helpers) without
retrieval, authority, facts, scope checks or journeys: evidence arrives already gathered and
labelled (ASSIST-06's workflow), and this module only prompts, validates and checks.

Order of work, and why:

1. no evidence -> ``no_answer`` with no LLM call (rule 4 of SPEC 1: abstain rather than guess);
2. render the prompt (deterministic, so its sha256 identifies it);
3. call the LLM; a reply that is not the JSON object is asked for once more (as policy-intel);
4. validate citations (``citations.validate``), then check every figure (``figures``);
5. any failure of the model or its output is an ``error`` answer, never an exception, so the
   workflow can still save the analysis and show what went wrong.
"""

from __future__ import annotations

import time
from collections.abc import Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime
from typing import Any

from llama_index.core.base.llms.types import ChatMessage, ChatResponse, MessageRole
from llama_index.core.llms import LLM

from de_assist.answer import prompts
from de_assist.answer.citations import (
    AnswerFormatError,
    Validation,
    no_answer,
    parse_answer,
    validate,
)
from de_assist.answer.figures import FigureReport, check_figures
from de_assist.answer.prompts import DEFAULT_PROMPT_ROWS, RenderedPrompt
from de_assist.answer.usage import Usage, llm_usage
from de_assist.types import Answer, AnswerStatus, Evidence, Turn

MAX_ATTEMPTS = 2
"""A reply that is not the answer JSON is asked for once more before the answer is an error."""


@dataclass
class AnswerTrace:
    """What one ``answer`` call did: the prompt sent, every raw reply, validation and checks.
    ``trace.build_trace`` puts it into the stored trace (SPEC 7.5)."""

    prompt: RenderedPrompt | None = None
    raw_outputs: list[str] = field(default_factory=list)
    attempts: int = 0
    json_mode: bool = False
    validation: Validation | None = None
    figures: FigureReport | None = None
    usage: Usage = field(default_factory=Usage)
    latency_ms: int = 0
    error: str | None = None
    skipped: str | None = None
    """Why no LLM call was made (``no_evidence``)."""

    def as_dict(self) -> dict[str, Any]:
        p = self.prompt
        return {
            "prompt_version": p.version if p else None,
            "system": p.system if p else None,
            "user": p.user if p else None,
            "prompt_sha256": p.sha256 if p else None,
            "raw_outputs": list(self.raw_outputs),
            "attempts": self.attempts,
            "json_mode": self.json_mode,
            "validation": self.validation.as_dict() if self.validation else None,
            "figures": self.figures.as_dicts() if self.figures else [],
            "usage": self.usage.as_dict(),
            "latency_ms": self.latency_ms,
            "error": self.error,
            "skipped": self.skipped,
        }


def _wants_json_mode(llm: LLM) -> bool:
    """JSON mode is asked for only from OpenAI-style clients that do not already set it (the
    ASSIST-02 provider sets it from config); other LLMs get the instruction in the prompt only,
    since an unknown ``response_format`` kwarg could break them."""
    try:
        from llama_index.llms.openai import OpenAI
    except ImportError:  # the OpenAI client is not installed: nothing to ask
        return False
    if not isinstance(llm, OpenAI):
        return False
    return "response_format" not in (llm.additional_kwargs or {})


class AnswerEngine:
    """Implements :class:`de_assist.types.Answerer`.

    ``last_trace`` holds the :class:`AnswerTrace` of the latest call, for one-question-at-a-time
    callers (CLI, tests). Concurrent callers use :meth:`answer_with_trace`, which returns the
    trace with the answer instead of sharing an attribute.
    """

    def __init__(
        self,
        llm: LLM,
        *,
        prompt_version: str = "answer.v1",
        prompt_rows: int = DEFAULT_PROMPT_ROWS,
        strict_citations: bool = True,
        model_name: str | None = None,
        json_mode: bool | None = None,
        generated_prompt_version: str = "answer.v2",
    ) -> None:
        prompts.get(prompt_version)  # an unknown version fails at construction, not per answer
        prompts.get(generated_prompt_version)
        self.llm = llm
        self.prompt_version = prompt_version
        self.generated_prompt_version = generated_prompt_version
        """Used instead when the evidence holds model-written SQL rows (ASSIST-10): its prompt
        says those rows are less certain. Answers without them keep ``prompt_version``."""
        self.prompt_rows = prompt_rows
        self.strict_citations = strict_citations
        self.model_name = model_name or _model_name(llm)
        self.json_mode = _wants_json_mode(llm) if json_mode is None else json_mode
        self.last_trace: AnswerTrace | None = None

    async def answer(
        self,
        question: str,
        evidence: Sequence[Evidence],
        *,
        history: Sequence[Turn] = (),
        as_of: datetime | None = None,
    ) -> Answer:
        ans, trace = await self.answer_with_trace(question, evidence, history=history, as_of=as_of)
        self.last_trace = trace
        return ans

    async def answer_with_trace(
        self,
        question: str,
        evidence: Sequence[Evidence],
        *,
        history: Sequence[Turn] = (),
        as_of: datetime | None = None,
    ) -> tuple[Answer, AnswerTrace]:
        started = time.perf_counter()
        trace = AnswerTrace(json_mode=self.json_mode)
        if not evidence:
            trace.skipped = "no_evidence"
            v = no_answer()
            trace.validation = v
            return self._finish(v.status, v.text, trace, started, {"reason": "no_evidence"}), trace
        version = self.version_for(evidence)
        try:
            trace.prompt = prompts.build_answer_prompt(
                question,
                evidence,
                history=history,
                as_of=as_of,
                prompt_rows=self.prompt_rows,
                version=version,
            )
            parsed = None
            last_format_error = ""
            for attempt in range(1, MAX_ATTEMPTS + 1):
                trace.attempts = attempt
                raw = await self._call(trace)
                try:
                    parsed = parse_answer(raw)
                    break
                except AnswerFormatError as exc:
                    last_format_error = str(exc)
            if parsed is None:
                raise AnswerFormatError(last_format_error)
        except Exception as exc:  # the model or its output failed: an error answer, not a crash
            trace.error = f"{type(exc).__name__}: {str(exc)[:300]}"
            text = "The answer could not be produced: the answer model failed."
            return self._finish("error", text, trace, started, {"error": trace.error}), trace

        v = validate(parsed, [ev.label for ev in evidence], strict=self.strict_citations)
        trace.validation = v
        status: AnswerStatus = v.status
        claims = v.claims
        if status in ("answered", "partial"):
            report = check_figures(
                v.claims,
                evidence,
                answer_text=v.text,
                used_labels=v.used_labels,
                prompt_rows=self.prompt_rows,
            )
            trace.figures = report
            claims = report.claims
            if not report.ok:
                status = "flagged"
        ans = self._finish(status, v.text, trace, started, None)
        return replace(ans, claims=claims, used_labels=v.used_labels), trace

    def version_for(self, evidence: Sequence[Evidence]) -> str:
        """The prompt version an answer over ``evidence`` uses."""
        if prompts.has_generated(evidence) and self.prompt_version == "answer.v1":
            return self.generated_prompt_version
        return self.prompt_version

    async def _call(self, trace: AnswerTrace) -> str:
        assert trace.prompt is not None
        messages = [
            ChatMessage(role=MessageRole.SYSTEM, content=trace.prompt.system),
            ChatMessage(role=MessageRole.USER, content=trace.prompt.user),
        ]
        kwargs: dict[str, Any] = (
            {"response_format": {"type": "json_object"}} if self.json_mode else {}
        )
        response: ChatResponse = await self.llm.achat(messages, **kwargs)
        raw = response.message.content or ""
        trace.raw_outputs.append(raw)
        trace.usage = trace.usage + llm_usage(
            response, [trace.prompt.system, trace.prompt.user], raw
        )
        return raw

    def _finish(
        self,
        status: AnswerStatus,
        text: str,
        trace: AnswerTrace,
        started: float,
        extra: dict[str, Any] | None,
    ) -> Answer:
        trace.latency_ms = round((time.perf_counter() - started) * 1000)
        checks: dict[str, Any] = {
            "citations": trace.validation.as_dict() if trace.validation else None,
            "figures": trace.figures.as_dicts() if trace.figures else [],
            "figures_ok": trace.figures.ok if trace.figures else None,
            "attempts": trace.attempts,
            "tokens_estimated": trace.usage.estimated,
        }
        if extra:
            checks.update(extra)
        return Answer(
            status=status,
            text=text,
            checks=checks,
            model=self.model_name,
            prompt_version=trace.prompt.version if trace.prompt else self.prompt_version,
            tokens_in=trace.usage.tokens_in,
            tokens_out=trace.usage.tokens_out,
            cost_usd=trace.usage.cost_usd,
            latency_ms=trace.latency_ms,
        )


def _model_name(llm: LLM) -> str | None:
    try:
        name = llm.metadata.model_name
    except Exception:  # a client whose metadata needs a connection
        return None
    return name or None
