"""Chat models: config -> a LlamaIndex ``LLM`` (policy-intel ``rag_core.providers.llms``).

``openrouter`` and ``openai_like`` both go through LlamaIndex's ``OpenAILike`` client (OpenRouter
speaks the OpenAI API). JSON output is requested where the config says so; the answer parser of
ASSIST-05 also accepts fenced or chatty JSON.

:class:`EvidenceEchoLLM` is the offline fake. It reads the labelled evidence in the prompt and
answers deterministically from the item that overlaps the question most, in the JSON shape of
SPEC section 7.2. The evidence blocks it reads (the answer prompt renders them this way)::

    <evidence label="D1" kind="query" name="run_list">
    ...free text, metadata lines, and for D / M a pipe table...
    | pipeline_id | runs | success_rate |
    |---|---|---|
    | P1 | 12 | 91.67 |
    </evidence>

    Question: how reliable was P1?

The question is the text after the last ``Question:``. A table row is answered as
``"pipeline_id P1, runs 12, success_rate 91.67"`` (every figure is a cell of the cited row, so the
figure check passes); a passage as its sentence that overlaps the question most.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping, Sequence
from typing import Any

from llama_index.core.base.llms.types import (
    CompletionResponse,
    CompletionResponseGen,
    LLMMetadata,
)
from llama_index.core.llms import LLM
from llama_index.core.llms.callbacks import llm_completion_callback
from llama_index.core.llms.custom import CustomLLM
from pydantic import Field

from de_assist.config import LLMConfig
from de_assist.providers._common import api_key, require, words

EVIDENCE_BLOCK = re.compile(
    r'<(evidence|source)\s+label="([A-Z]\d+)"([^>]*)>\n?(.*?)\n?</\1>', re.S | re.IGNORECASE
)
"""``<evidence label="D1" ...>body</evidence>``; policy-intel's ``<source label="S1">`` too."""
_QUESTION = re.compile(r"question\s*:", re.IGNORECASE)
_SENTENCE = re.compile(r"(?<=[.!?])\s+|\n+")
_SEPARATOR_ROW = re.compile(r"^\|?\s*:?-{2,}")


def build_llm(cfg: LLMConfig, *, env: Mapping[str, str] | None = None) -> LLM:
    """The configured chat model. OpenRouter needs its key; a local openai_like server only
    when the config names a key variable."""
    if cfg.provider == "fake":
        return EvidenceEchoLLM(model=cfg.model)
    options: dict[str, Any] = dict(cfg.options)
    extra: dict[str, Any] = {
        **({"response_format": {"type": "json_object"}} if cfg.json_mode else {}),
        **options.pop("additional_kwargs", {}),
    }
    required = cfg.provider == "openrouter" or bool(cfg.api_key_env)
    key = api_key(cfg.resolved_key_env, provider=cfg.provider, required=required, env=env)
    kwargs: dict[str, Any] = {"max_tokens": cfg.max_output_tokens, "timeout": cfg.timeout_s}
    if cfg.temperature is not None:
        kwargs["temperature"] = cfg.temperature
    mod = require("llama_index.llms.openai_like")
    llm: LLM = mod.OpenAILike(
        model=cfg.model,
        api_base=cfg.resolved_base_url,
        api_key=key or "not-needed",
        is_chat_model=True,
        is_function_calling_model=False,
        context_window=cfg.context_window,
        additional_kwargs=extra,
        **kwargs,
        **options,
    )
    return llm


# --------------------------------------------------------------------------- offline fake
def _question(prompt: str) -> str:
    parts = _QUESTION.split(EVIDENCE_BLOCK.sub(" ", prompt))
    return parts[-1] if len(parts) > 1 else EVIDENCE_BLOCK.sub(" ", prompt)


def _cells(line: str) -> list[str]:
    return [c.strip() for c in line.strip().strip("|").split("|")]


def _table(body: str) -> tuple[list[str], list[list[str]]]:
    """Header and data rows of the first pipe table in ``body`` (empty when there is none)."""
    lines = [ln for ln in body.splitlines() if ln.strip().startswith("|")]
    if not lines:
        return [], []
    header = _cells(lines[0])
    rows = [_cells(ln) for ln in lines[1:] if not _SEPARATOR_ROW.match(ln.strip())]
    return header, rows


def _best(candidates: Sequence[str], question: set[str]) -> tuple[int, int]:
    """(index, overlap) of the candidate sharing most words with the question; first on ties."""
    best, best_overlap = 0, -1
    for i, text in enumerate(candidates):
        overlap = len(question & set(words(text)))
        if overlap > best_overlap:
            best, best_overlap = i, overlap
    return best, best_overlap


def echo_answer(prompt: str) -> dict[str, Any]:
    """The fake's answer for ``prompt`` (also usable without an LLM object)."""
    question = set(words(_question(prompt)))
    blocks = [
        (m.group(2), m.group(3) + " " + m.group(4), m.group(4))
        for m in EVIDENCE_BLOCK.finditer(prompt)
    ]
    if not blocks or not question:
        return {"status": "no_answer", "answer": "", "claims": []}
    i, overlap = _best([b[1] for b in blocks], question)
    if overlap < 1:
        return {"status": "no_answer", "answer": "", "claims": []}
    label, _, body = blocks[i]
    header, rows = _table(body)
    if header and rows:
        row = rows[_best([" ".join(r) for r in rows], question)[0]]
        pairs = [
            f"{h} {v}"
            for h, v in zip(header, row, strict=False)
            if v and v.lower() not in ("none", "null")
        ]
        text = ", ".join(pairs)
    elif header:  # a table with no rows: nothing to report
        return {"status": "no_answer", "answer": "", "claims": []}
    else:
        sentences = [s.strip() for s in _SENTENCE.split(body) if s.strip()]
        text = sentences[_best(sentences, question)[0]] if sentences else body.strip()
    return {
        "status": "answered",
        "answer": f"{text} [{label}]",
        "claims": [{"text": text, "sources": [label]}],
    }


class EvidenceEchoLLM(CustomLLM):
    """Deterministic stand-in: answers with the evidence that overlaps the question most and
    cites its label; abstains (``no_answer``) when nothing overlaps. Always valid JSON.
    Tests and offline dry runs only."""

    model: str = "evidence-echo"
    forced: Any = None
    """A str (raw output) or a mapping (dumped as JSON) to return instead of the echo."""
    prompts: list[str] = Field(default_factory=list)
    """Every prompt received, for tests."""

    @classmethod
    def class_name(cls) -> str:
        return "EvidenceEchoLLM"

    @property
    def metadata(self) -> LLMMetadata:
        return LLMMetadata(
            model_name=self.model, is_chat_model=False, context_window=128_000, num_output=2048
        )

    def _answer(self, prompt: str) -> str:
        self.prompts.append(prompt)
        if isinstance(self.forced, str):
            return self.forced
        if self.forced is not None:
            return json.dumps(self.forced)
        return json.dumps(echo_answer(prompt))

    @llm_completion_callback()
    def complete(self, prompt: str, formatted: bool = False, **kwargs: Any) -> CompletionResponse:
        return CompletionResponse(text=self._answer(prompt))

    @llm_completion_callback()
    def stream_complete(
        self, prompt: str, formatted: bool = False, **kwargs: Any
    ) -> CompletionResponseGen:
        text = self._answer(prompt)
        yield CompletionResponse(text=text, delta=text)


__all__ = ["EVIDENCE_BLOCK", "EvidenceEchoLLM", "build_llm", "echo_answer"]
