"""Fusing the dense and keyword rankings of hybrid retrieval (policy-intel, unchanged).

* ``rrf``: Reciprocal Rank Fusion, ``score = sum over rankings of 1 / (k + rank)``. Ranks only,
  so it is robust to the two sides having incomparable score scales.
* ``relative_score``: min-max normalise each side to 0..1, then ``alpha*dense + (1-alpha)*sparse``.
* ``interleave``: take turns (first of ranking 1, first of ranking 2, second of 1 ...), skipping
  repeats. A passage either ranking puts near its top stays near the top.

All return fresh ``NodeWithScore`` objects whose score is the FUSED score (not a similarity).
"""

from __future__ import annotations

from collections.abc import Sequence

from llama_index.core.schema import NodeWithScore


def rrf(rankings: Sequence[Sequence[NodeWithScore]], k: int = 60) -> list[NodeWithScore]:
    scores: dict[str, float] = {}
    nodes: dict[str, NodeWithScore] = {}
    for ranking in rankings:
        for rank, item in enumerate(ranking, start=1):
            nid = item.node.node_id
            scores[nid] = scores.get(nid, 0.0) + 1.0 / (k + rank)
            nodes.setdefault(nid, item)
    order = sorted(scores, key=lambda n: scores[n], reverse=True)
    return [NodeWithScore(node=nodes[n].node, score=round(scores[n], 6)) for n in order]


def interleave(rankings: Sequence[Sequence[NodeWithScore]], k: int = 60) -> list[NodeWithScore]:
    """Round robin over the rankings, first ranking first, repeats skipped;
    score = 1 / (k + merged rank)."""
    out: list[NodeWithScore] = []
    seen: set[str] = set()
    for i in range(max((len(r) for r in rankings), default=0)):
        for ranking in rankings:
            if i < len(ranking) and ranking[i].node.node_id not in seen:
                seen.add(ranking[i].node.node_id)
                out.append(ranking[i])
    return [
        NodeWithScore(node=n.node, score=round(1.0 / (k + rank), 6))
        for rank, n in enumerate(out, start=1)
    ]


def _normalise(items: Sequence[NodeWithScore]) -> dict[str, float]:
    if not items:
        return {}
    values = [i.score or 0.0 for i in items]
    lo, hi = min(values), max(values)
    if hi == lo:
        return {i.node.node_id: 1.0 for i in items}
    return {i.node.node_id: ((i.score or 0.0) - lo) / (hi - lo) for i in items}


def relative_score(
    dense: Sequence[NodeWithScore], sparse: Sequence[NodeWithScore], alpha: float = 0.5
) -> list[NodeWithScore]:
    d, s = _normalise(dense), _normalise(sparse)
    nodes = {i.node.node_id: i for i in [*dense, *sparse]}
    fused = {nid: alpha * d.get(nid, 0.0) + (1 - alpha) * s.get(nid, 0.0) for nid in nodes}
    order = sorted(fused, key=lambda n: fused[n], reverse=True)
    return [NodeWithScore(node=nodes[n].node, score=round(fused[n], 6)) for n in order]
