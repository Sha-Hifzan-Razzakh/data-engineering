"""ASSIST-02: providers and their offline fakes."""

from __future__ import annotations

import json
from pathlib import Path

import httpx
import pytest
from pydantic import Field

from de_assist.config import EmbeddingConfig, LLMConfig, RerankerConfig
from de_assist.providers._common import ProviderConfigError, ProviderNotInstalled, require
from de_assist.providers.embeddings import (
    AssistEmbedding,
    EmbeddingDimensionMismatch,
    HashEmbedding,
    build_embedding,
)
from de_assist.providers.llms import EvidenceEchoLLM, build_llm, echo_answer
from de_assist.providers.rerankers import HttpScorer, OverlapScorer, RerankError, build_scorer

PROMPT = """Answer from the evidence.

<evidence label="D1" kind="query" name="run_list">
analysed_at: 2026-12-22T09:00:00+00:00
| pipeline_id | runs | success_rate |
|---|---|---|
| P1 | 12 | 91.67 |
| P2 | 4 | 100.0 |
</evidence>

<evidence label="S1" kind="doc" doc="docs/e1/runbooks/backfill.md">
A backfill runs one DAG run per day. Three intervals run at once.
</evidence>

Question: how many runs did P2 have and what was its success_rate?
"""


def test_echo_answers_from_the_best_table_row_with_its_label() -> None:
    out = echo_answer(PROMPT)
    assert out["status"] == "answered"
    assert out["claims"] == [
        {"text": "pipeline_id P2, runs 4, success_rate 100.0", "sources": ["D1"]}
    ]
    assert out["answer"].endswith("[D1]")


def test_echo_answers_from_a_passage_and_abstains_without_overlap() -> None:
    prompt = PROMPT.replace(
        "Question: how many runs did P2 have and what was its success_rate?",
        "Question: how many intervals does a backfill run at once?",
    )
    out = echo_answer(prompt)
    assert out["claims"][0]["sources"] == ["S1"]
    assert out["claims"][0]["text"] == "Three intervals run at once."
    none = echo_answer(
        PROMPT.replace("how many runs did P2 have and what was its success_rate?", "zebra giraffe?")
    )
    assert none == {"status": "no_answer", "answer": "", "claims": []}
    assert echo_answer("Question: anything?")["status"] == "no_answer"


async def test_echo_llm_returns_valid_json_and_records_prompts() -> None:
    llm = build_llm(LLMConfig(provider="fake", model="evidence-echo"))
    assert isinstance(llm, EvidenceEchoLLM)
    res = await llm.acomplete(PROMPT)
    assert json.loads(res.text)["status"] == "answered"
    assert llm.prompts == [PROMPT]
    llm.forced = {"status": "partial", "answer": "x", "claims": []}
    assert json.loads(llm.complete("p").text)["status"] == "partial"
    llm.forced = "not json"
    assert llm.complete("p").text == "not json"


def test_openrouter_needs_its_key_and_uses_openai_like() -> None:
    cfg = LLMConfig(provider="openrouter", model="z-ai/glm-5.3")
    with pytest.raises(ProviderConfigError, match="OPENROUTER_API_KEY"):
        build_llm(cfg, env={})
    llm = build_llm(cfg, env={"OPENROUTER_API_KEY": "k"})
    assert type(llm).__name__ == "OpenAILike"
    assert llm.api_base == "https://openrouter.ai/api/v1"  # type: ignore[attr-defined]
    assert llm.additional_kwargs["response_format"] == {"type": "json_object"}  # type: ignore[attr-defined]


def test_require_names_the_missing_extra() -> None:
    with pytest.raises(ProviderNotInstalled, match=r"pip install -e '\.\[assist\]'"):
        require("llama_index.no_such_module")
    with pytest.raises(ProviderNotInstalled, match="pip install some-package"):
        require("llama_index.no_such_module", package="some-package")


def test_hash_embedding_is_deterministic_and_unit_length() -> None:
    e = HashEmbedding(dimensions=64)
    a, b = e.get_text_embedding("ledger balance"), e.get_text_embedding("ledger balance")
    assert a == b and len(a) == 64
    assert abs(sum(v * v for v in a) - 1.0) < 1e-9
    same = sum(x * y for x, y in zip(a, e.get_query_embedding("balance ledger"), strict=True))
    other = sum(x * y for x, y in zip(a, e.get_query_embedding("zebra"), strict=True))
    assert same > other


class _Counting(HashEmbedding):
    seen: list[str] = Field(default_factory=list)

    async def _aget_text_embeddings(self, texts: list[str]) -> list[list[float]]:
        self.seen.extend(texts)
        return [self._vec(t) for t in texts]


async def test_wrapper_prefixes_checks_dims_and_caches(tmp_path: Path) -> None:
    inner = _Counting(dimensions=32)
    cfg = EmbeddingConfig(provider="openai", model="m", dimensions=32, document_prefix="doc: ")
    emb = build_embedding(cfg, cache_dir=tmp_path, inner=inner)
    assert isinstance(emb, AssistEmbedding)
    first = await emb.aget_text_embedding_batch(["a b c", "d e f"])
    assert inner.seen == ["doc: a b c", "doc: d e f"]  # the document prefix is applied
    again = await emb.aget_text_embedding_batch(["a b c", "d e f"])
    assert again == first and len(inner.seen) == 2  # served from the cache
    assert (tmp_path / "embeddings.sqlite").exists()
    wrong = build_embedding(
        EmbeddingConfig(provider="fake", dimensions=16), inner=HashEmbedding(dimensions=8)
    )
    with pytest.raises(EmbeddingDimensionMismatch):
        await wrong.aget_query_embedding("x")


def test_openai_embedding_needs_its_key() -> None:
    cfg = EmbeddingConfig(provider="openai", model="text-embedding-3-small", dimensions=1536)
    with pytest.raises(ProviderConfigError, match="OPENAI_API_KEY"):
        build_embedding(cfg, env={})
    emb = build_embedding(cfg, env={"OPENAI_API_KEY": "k"})
    assert type(emb.inner).__name__ == "OpenAIEmbedding"


async def test_rerankers() -> None:
    assert build_scorer(RerankerConfig()) is None
    fake = build_scorer(RerankerConfig(enabled=True, provider="fake"))
    assert isinstance(fake, OverlapScorer)
    scores = await fake.score("ledger balance", ["the ledger balance", "nothing here"])
    assert scores[0] > scores[1]
    fake.fail = True
    with pytest.raises(RerankError):
        await fake.score("q", ["p"])

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        assert body["top_n"] == 2
        return httpx.Response(
            200,
            json={
                "results": [
                    {"index": 1, "relevance_score": 0.9},
                    {"index": 0, "relevance_score": 0.1},
                ]
            },
        )

    http = HttpScorer(
        "m", "http://rerank.test/rerank", None, 5, transport=httpx.MockTransport(handler)
    )
    assert await http.score("q", ["a", "b"]) == [0.1, 0.9]
    broken = HttpScorer(
        "m",
        "http://rerank.test/rerank",
        None,
        5,
        transport=httpx.MockTransport(lambda r: httpx.Response(500)),
    )
    with pytest.raises(RerankError):
        await broken.score("q", ["a"])
