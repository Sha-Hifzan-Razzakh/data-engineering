"""Steps after retrieval, in this order (policy-intel ``rag_core.retrieval.postprocessors``):

* ``Reranker``: re-score the first ``candidates`` chunks with a rerank scorer (off by default).
  Chunks beyond the window are dropped (two score scales in one ranking would mean nothing). On
  failure: keep retrieval order (``fallback``) or raise (``fail``).
* ``EvidenceSelector``: skip identical text and the same chunk twice, keep the context token
  budget, keep ``top_k``. Every candidate left out is noted with its reason, for the trace.

Not brought: near-duplicate merging of website copies, neighbours, whole sections (policy corpus
features).
"""

from __future__ import annotations

import logging
import math
from dataclasses import dataclass, field
from typing import Any

from llama_index.core.schema import NodeWithScore

from de_assist.config import RerankerConfig
from de_assist.ingestion.tokens import get_tokenizer
from de_assist.providers.rerankers import RerankError, Scorer

log = logging.getLogger(__name__)


@dataclass
class RerankOutcome:
    nodes: list[NodeWithScore]
    reranked: bool
    fallback: bool
    error: str | None = None


def _transform(score: float, how: str) -> float:
    if how == "sigmoid" and math.isfinite(score):
        return 1 / (1 + math.exp(-score))
    return score


class Reranker:
    def __init__(self, scorer: Scorer, cfg: RerankerConfig) -> None:
        self.scorer, self.cfg = scorer, cfg

    async def rerank(self, question: str, nodes: list[NodeWithScore]) -> RerankOutcome:
        if not nodes:
            return RerankOutcome([], False, False)
        head = nodes[: self.cfg.candidates]
        try:
            raw = await self.scorer.score(question, [n.node.get_content() for n in head])
        except RerankError as exc:
            if self.cfg.on_error == "fail":
                raise
            log.warning("rerank failed, keeping retrieval order: %s", exc)
            return RerankOutcome(nodes, False, True, str(exc))
        rescored = [
            NodeWithScore(node=n.node, score=_transform(s, self.cfg.score_transform))
            for n, s in zip(head, raw, strict=True)
        ]
        rescored.sort(key=lambda n: n.score or 0.0, reverse=True)
        if self.cfg.score_threshold is not None:
            rescored = [n for n in rescored if (n.score or 0.0) >= self.cfg.score_threshold]
        return RerankOutcome(rescored, True, False)


@dataclass
class EvidenceSelector:
    top_k: int = 8
    max_context_tokens: int = 6000
    tokenizer: str = "words"
    dropped: list[dict[str, Any]] = field(default_factory=list)
    """Candidates left out by the last ``select``, with the reason."""

    def select(self, nodes: list[NodeWithScore], top_k: int | None = None) -> list[NodeWithScore]:
        limit = top_k or self.top_k
        budget = self.max_context_tokens
        tok = get_tokenizer(self.tokenizer)
        self.dropped = []
        seen_text: set[str] = set()
        places: set[tuple[Any, ...]] = set()
        out: list[NodeWithScore] = []

        def note(n: NodeWithScore, reason: str) -> None:
            self.dropped.append(
                {
                    "chunk_id": n.node.node_id,
                    "doc_key": n.node.metadata.get("doc_key"),
                    "reason": reason,
                }
            )

        for i, n in enumerate(nodes):
            if len(out) >= limit:
                self.dropped.append({"reason": "beyond_top_k", "count": len(nodes) - i})
                break
            text = n.node.get_content()
            meta = n.node.metadata
            place = (meta.get("doc_key"), meta.get("doc_version"), meta.get("chunk_index"))
            if text in seen_text:
                note(n, "duplicate_text")
                continue
            if place[2] is not None and place in places:
                note(n, "same_chunk_twice")
                continue
            cost = int(meta.get("token_count") or tok.count(text))
            if cost > budget:
                note(n, "over_budget")
                continue
            budget -= cost
            seen_text.add(text)
            places.add(place)
            out.append(n)
        return out
