"""Reranker scorers: (question, passages) -> one relevance score per passage, in input order.

One protocol behind one postprocessor (``de_assist.retrieval.postprocessors.Reranker``) gives
every provider the same candidate window, score transform, threshold and fallback on error.
Kept from policy-intel: ``http`` (the Cohere / Jina / vLLM ``/rerank`` shape) and the ``fake``
word-overlap scorer. Off by default.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Protocol

import httpx

from de_assist.config import RerankerConfig
from de_assist.providers._common import api_key, words


class RerankError(RuntimeError):
    pass


class Scorer(Protocol):
    name: str
    model: str

    async def score(self, query: str, passages: list[str]) -> list[float]: ...


class HttpScorer:
    """``{model, query, documents, top_n}`` -> ``{results: [{index, relevance_score}]}``."""

    def __init__(
        self,
        model: str,
        url: str,
        key: str | None,
        timeout: float,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.name, self.model, self.url = "http", model, url
        headers = {"Authorization": f"Bearer {key}"} if key else {}
        self._client = httpx.AsyncClient(timeout=timeout, headers=headers, transport=transport)

    async def score(self, query: str, passages: list[str]) -> list[float]:
        body: dict[str, Any] = {
            "model": self.model,
            "query": query,
            "documents": passages,
            "top_n": len(passages),
            "return_documents": False,
        }
        try:
            r = await self._client.post(self.url, json=body)
            r.raise_for_status()
            results = r.json()["results"]
        except Exception as exc:
            raise RerankError(f"http rerank failed: {type(exc).__name__}") from exc
        scores = [float("-inf")] * len(passages)
        for item in results:
            scores[int(item["index"])] = float(item["relevance_score"])
        return scores

    async def aclose(self) -> None:
        await self._client.aclose()


class OverlapScorer:
    """Share of question words found in the passage (+1 if it contains ``prefer``). Tests only."""

    def __init__(self, model: str = "fake-rerank", prefer: str | None = None) -> None:
        self.name, self.model, self.prefer = "fake", model, prefer
        self.fail = False
        self.calls = 0

    async def score(self, query: str, passages: list[str]) -> list[float]:
        self.calls += 1
        if self.fail:
            raise RerankError("forced failure")
        q = set(words(query))
        out = []
        for p in passages:
            s = len(q & set(words(p))) / (len(q) or 1)
            out.append(s + (1.0 if self.prefer and self.prefer.lower() in p.lower() else 0.0))
        return out


def build_scorer(cfg: RerankerConfig, *, env: Mapping[str, str] | None = None) -> Scorer | None:
    """The configured scorer, or None when reranking is off."""
    if not cfg.enabled:
        return None
    if cfg.provider == "fake":
        return OverlapScorer(cfg.model or "fake-rerank")
    assert cfg.url is not None and cfg.model is not None  # checked by RerankerConfig
    key = api_key(cfg.api_key_env, provider="http", required=bool(cfg.api_key_env), env=env)
    return HttpScorer(cfg.model, cfg.url, key, cfg.timeout_s)
