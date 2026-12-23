"""DocRetriever: a LlamaIndex retriever over the DocStore (policy-intel ``PolicyRetriever``).

========  =================================================================================
dense     query embedding -> dense search (optional similarity floor)
sparse    BM25 terms -> sparse search (IDF applied by Qdrant)
hybrid    both in parallel -> fused in Python (RRF or relative score)
routed    dense, but a question holding an identifier goes to sparse
========  =================================================================================

With ``retrieval.route_identifiers`` (the default) dense and hybrid route identifier questions to
sparse too: exact names are what BM25 finds and embeddings blur. An identifier is a
schema-qualified table (``gold.fact_transaction``, ``ctl.run``), a DAG or pipeline id
(``e1_berka_daily``, ``e1_p1_core_banking``, ``P1``), a run (``run 123``, ``run_id 7``) or a rule
id (``D01a``). Changed from policy-intel: those patterns replace its course / policy codes.

Every intermediate ranking (dense, sparse, fused) is kept in ``CandidateSet.stages`` so the
trace can answer "did BM25 find it and fusion lose it?".
"""

from __future__ import annotations

import asyncio
import re
from dataclasses import dataclass, field

from llama_index.core.async_utils import asyncio_run
from llama_index.core.base.base_retriever import BaseRetriever
from llama_index.core.base.embeddings.base import BaseEmbedding
from llama_index.core.schema import NodeWithScore, QueryBundle

from de_assist.config import AssistConfig
from de_assist.store import fusion
from de_assist.store.qdrant import DocStore, SearchFilters, build_filter

SCHEMAS = ("src", "bronze", "silver", "gold", "ctl", "quarantine", "stage", "analytics", "assist")
IDENTIFIER_PATTERNS: dict[str, re.Pattern[str]] = {
    "table": re.compile(rf"\b(?:{'|'.join(SCHEMAS)})\.[a-z_][a-z0-9_]*\b", re.IGNORECASE),
    "dag": re.compile(r"\be1_[a-z0-9_]+\b", re.IGNORECASE),
    "pipeline": re.compile(r"\bP[1-9]\b"),
    "run": re.compile(r"\brun(?:[ _]?id)?\s*#?\s*\d+\b", re.IGNORECASE),
    "rule": re.compile(r"\b[A-Z]\d{2}[a-z]?\b"),
}


def identifiers(question: str) -> dict[str, list[str]]:
    """Identifiers found in the question, by kind (empty kinds left out)."""
    found = {k: p.findall(question) for k, p in IDENTIFIER_PATTERNS.items()}
    return {k: v for k, v in found.items() if v}


def route(strategy: str, question: str, route_identifiers: bool = True) -> str:
    """The strategy one question is searched with."""
    has_id = bool(identifiers(question))
    if strategy == "routed":
        return "sparse" if has_id else "dense"
    if route_identifiers and has_id and strategy in ("dense", "hybrid"):
        return "sparse"
    return strategy


@dataclass
class CandidateSet:
    nodes: list[NodeWithScore]
    score_kind: str
    """``cosine`` (dense), ``bm25`` (sparse), ``rrf`` / ``relative_score`` (hybrid)."""
    strategy: str
    """The strategy actually used (after routing)."""
    stages: dict[str, list[NodeWithScore]] = field(default_factory=dict)
    identifiers: dict[str, list[str]] = field(default_factory=dict)


class DocRetriever(BaseRetriever):
    def __init__(self, config: AssistConfig, store: DocStore, embed_model: BaseEmbedding) -> None:
        super().__init__()
        self.config, self.store, self.embed_model = config, store, embed_model

    def candidate_limit(self, top_k: int | None = None) -> int:
        r, rr = self.config.retrieval, self.config.reranker
        return max(r.candidate_k, top_k or r.top_k, rr.candidates if rr.enabled else 0)

    async def search(
        self, question: str, *, filters: SearchFilters | None = None, limit: int | None = None
    ) -> CandidateSet:
        r = self.config.retrieval
        ids = identifiers(question)
        strategy = route(r.strategy, question, r.route_identifiers)
        limit = limit or self.candidate_limit()
        flt = build_filter(filters)

        if strategy == "sparse":
            hits = await self.store.sparse_search(question, limit, flt)
            return CandidateSet(hits, "bm25", strategy, {"sparse": hits}, ids)

        vector = await self.embed_model.aget_query_embedding(question)
        if strategy == "dense":
            hits = await self.store.dense_search(vector, limit, flt)
            if r.dense_score_threshold is not None:
                hits = [h for h in hits if (h.score or 0.0) >= r.dense_score_threshold]
            return CandidateSet(hits, self.config.qdrant.distance, strategy, {"dense": hits}, ids)

        dense, sparse = await asyncio.gather(
            self.store.dense_search(vector, limit, flt),
            self.store.sparse_search(question, limit, flt),
        )
        if r.fusion == "rrf":
            fused = fusion.rrf([dense, sparse], k=r.rrf_k)
        else:
            fused = fusion.relative_score(dense, sparse, alpha=r.alpha)
        fused = fused[:limit]
        stages = {"dense": dense, "sparse": sparse, "fused": fused}
        return CandidateSet(fused, r.fusion, strategy, stages, ids)

    async def _aretrieve(self, query_bundle: QueryBundle) -> list[NodeWithScore]:
        return (await self.search(query_bundle.query_str)).nodes

    def _retrieve(self, query_bundle: QueryBundle) -> list[NodeWithScore]:
        nodes: list[NodeWithScore] = asyncio_run(self._aretrieve(query_bundle))
        return nodes
