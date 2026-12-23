"""Fixtures of the answer engine tests: a scripted fake LLM and small evidence builders.

The fake is our own ``CustomLLM`` (not ASSIST-02's providers): each call pops the next scripted
reply, so a test states exactly what the model said. Token counting is pinned to the word
estimate, so no test depends on tiktoken being able to download its encoding.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any

import pytest
from llama_index.core.base.llms.types import (
    CompletionResponse,
    CompletionResponseGen,
    LLMMetadata,
)
from llama_index.core.llms.callbacks import llm_completion_callback
from llama_index.core.llms.custom import CustomLLM
from pydantic import Field

from de_assist.answer import usage
from de_assist.types import AsOf, DocChunk, Evidence, MartResult, QueryResult, label_evidence

NOW = datetime(2026, 12, 22, 9, 0, tzinfo=UTC)
DATA = datetime(2026, 12, 22, 6, 0, tzinfo=UTC)


class ScriptedLLM(CustomLLM):
    """Returns the scripted replies in order; an Exception in the script is raised instead."""

    replies: list[Any] = Field(default_factory=list)
    report_usage: bool = True
    prompts: list[str] = Field(default_factory=list)
    call_kwargs: list[dict[str, Any]] = Field(default_factory=list)

    @property
    def metadata(self) -> LLMMetadata:
        return LLMMetadata(model_name="scripted-test", is_chat_model=False)

    def _next(self, prompt: str, kwargs: dict[str, Any]) -> CompletionResponse:
        self.prompts.append(prompt)
        self.call_kwargs.append(kwargs)
        reply = self.replies.pop(0) if self.replies else {"status": "no_answer", "answer": ""}
        if isinstance(reply, Exception):
            raise reply
        text = reply if isinstance(reply, str) else json.dumps(reply)
        raw = {"usage": {"prompt_tokens": 120, "completion_tokens": 30, "cost": 0.0012}}
        return CompletionResponse(text=text, raw=raw if self.report_usage else None)

    @llm_completion_callback()  # type: ignore[misc]
    def complete(self, prompt: str, formatted: bool = False, **kwargs: Any) -> CompletionResponse:
        return self._next(prompt, kwargs)

    @llm_completion_callback()  # type: ignore[misc]
    def stream_complete(
        self, prompt: str, formatted: bool = False, **kwargs: Any
    ) -> CompletionResponseGen:
        resp = self._next(prompt, kwargs)

        def gen() -> CompletionResponseGen:
            yield resp

        return gen()

    @property
    def calls(self) -> int:
        return len(self.prompts)


@pytest.fixture(autouse=True)
def _no_tiktoken(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(usage, "_encoding", lambda: None)


def query(
    name: str = "run_list",
    columns: Sequence[str] = ("run_id", "pipeline_id", "status", "duration_s"),
    rows: Sequence[Sequence[Any]] = (
        (101, "P1", "succeeded", 12.5),
        (102, "P1", "failed", 3.0),
        (103, "P1", "succeeded", 1250.25),
    ),
    params: dict[str, Any] | None = None,
    truncated: bool = False,
) -> QueryResult:
    return QueryResult(
        name=name,
        params=params if params is not None else {"pipeline_id": "P1", "days": 7},
        columns=tuple(columns),
        rows=tuple(tuple(r) for r in rows),
        row_count=len(rows),
        truncated=truncated,
        as_of=AsOf(analysed_at=NOW, data_as_of=DATA, run_ids=(101, 102, 103)),
        sql_sha256="a" * 64,
    )


def mart(
    rows: Sequence[Sequence[Any]] = (("P1", "2026-12-21", 4, 91.67, "-3.25"),),
) -> MartResult:
    return MartResult(
        recipe="run_reliability_daily",
        version="1",
        params={"days": 30},
        recipe_run_id=9,
        reused=True,
        columns=("pipeline_id", "day", "runs", "success_rate", "change_pct"),
        rows=tuple(tuple(r) for r in rows),
        row_count=len(rows),
        truncated=False,
        as_of=AsOf(
            analysed_at=NOW,
            data_as_of=DATA,
            business_as_of=datetime(2026, 12, 21, tzinfo=UTC),
            run_ids=(101,),
        ),
        mart="analytics.run_reliability_daily",
    )


RUNBOOK = "The load retries 3 times, then quarantines rows that fail rule R7."


def doc(text: str = RUNBOOK) -> DocChunk:
    return DocChunk(
        chunk_id="c1",
        doc_key="docs/e1/runbooks/p1.md",
        doc_version="d" * 8,
        source_kind="runbook",
        section="P1 \u203a Retries",
        text=text,
        score=0.8,
        indexed_at=NOW,
    )


def evidence() -> list[Evidence]:
    """D1 run_list, M1 run_reliability_daily, S1 a runbook passage."""
    return label_evidence([query()], [mart()], [doc()])
