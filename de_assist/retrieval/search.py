"""DocIndex: the ``DocSearch`` of the answer workflow, and the indexer behind ``de-assist index``.

``search`` returns ``DocChunk``s (``de_assist.types``) with their ``doc_version``, ``commit_sha``
and ``indexed_at``, so an S evidence item says which state of the docs it quotes. The retrieval
stages of a search (dense / sparse / fused rankings, rerank, selection) come back from
``search_with_trace``; ``last_search_trace`` keeps the latest one for callers that run one search
at a time (concurrent callers should use ``search_with_trace``).

``build_doc_index(config, settings)`` wires the store, the embedding model and the optional
reranker from the config profile.
"""

from __future__ import annotations

import os
import time
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast, get_args

from llama_index.core.base.embeddings.base import BaseEmbedding
from llama_index.core.schema import NodeWithScore
from qdrant_client import AsyncQdrantClient, QdrantClient

from de_assist.config import AssistConfig
from de_assist.ingestion.corpus import discover, resolve_paths
from de_assist.ingestion.indexer import Indexer, IndexReport
from de_assist.providers._common import ProviderConfigError
from de_assist.providers.embeddings import build_embedding
from de_assist.providers.rerankers import build_scorer
from de_assist.retrieval.postprocessors import EvidenceSelector, Reranker
from de_assist.retrieval.retriever import DocRetriever
from de_assist.settings import AssistSettings
from de_assist.store.qdrant import DocStore, SearchFilters
from de_assist.types import DocChunk, SourceKind

SOURCE_KINDS: tuple[str, ...] = get_args(SourceKind)


def _parse_time(value: Any) -> datetime:
    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value)
        except ValueError:
            parsed = datetime.fromtimestamp(0, UTC)
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)
    return datetime.fromtimestamp(0, UTC)


def to_doc_chunk(n: NodeWithScore) -> DocChunk:
    m = n.node.metadata
    kind = m.get("source_kind")
    return DocChunk(
        chunk_id=n.node.node_id,
        doc_key=str(m.get("doc_key", "")),
        doc_version=str(m.get("doc_version", "")),
        source_kind=cast(SourceKind, kind if kind in SOURCE_KINDS else "other"),
        section=m.get("section"),
        text=n.node.get_content(),
        score=None if n.score is None else round(float(n.score), 6),
        indexed_at=_parse_time(m.get("indexed_at")),
        commit_sha=m.get("commit_sha"),
    )


def _ranking(nodes: Sequence[NodeWithScore]) -> list[dict[str, Any]]:
    return [
        {
            "rank": i,
            "chunk_id": n.node.node_id,
            "doc_key": n.node.metadata.get("doc_key"),
            "section": n.node.metadata.get("section"),
            "score": None if n.score is None else round(float(n.score), 6),
        }
        for i, n in enumerate(nodes, start=1)
    ]


class DocIndex:
    """Document search and indexing over one Qdrant collection."""

    def __init__(
        self,
        config: AssistConfig,
        store: DocStore,
        embedding: BaseEmbedding,
        *,
        repo_root: Path,
        reranker: Reranker | None = None,
    ) -> None:
        self.config, self.store, self.embedding = config, store, embedding
        self.repo_root = repo_root
        self.reranker = reranker
        self.retriever = DocRetriever(config, store, embedding)
        self.indexer = Indexer(config, store, embedding)
        self._last_trace: dict[str, Any] | None = None

    async def search(
        self, text: str, *, top_k: int = 8, source_kinds: Sequence[SourceKind] | None = None
    ) -> list[DocChunk]:
        chunks, trace = await self.search_with_trace(text, top_k=top_k, source_kinds=source_kinds)
        self._last_trace = trace
        return chunks

    def last_search_trace(self) -> dict[str, Any] | None:
        """Retrieval stages of the last ``search`` (None before the first)."""
        return self._last_trace

    async def search_with_trace(
        self, text: str, *, top_k: int = 8, source_kinds: Sequence[SourceKind] | None = None
    ) -> tuple[list[DocChunk], dict[str, Any]]:
        started = time.perf_counter()
        r = self.config.retrieval
        k = max(1, min(top_k, r.max_top_k))
        await self.store.ensure()
        filters = SearchFilters(source_kinds=list(source_kinds) if source_kinds else None)
        cands = await self.retriever.search(
            text, filters=filters, limit=self.retriever.candidate_limit(k)
        )
        stages = {name: _ranking(nodes) for name, nodes in cands.stages.items()}
        nodes = cands.nodes
        rerank: dict[str, Any] = {"applied": False, "fallback": False, "error": None}
        if self.reranker is not None:
            outcome = await self.reranker.rerank(text, nodes)
            rerank = {
                "applied": outcome.reranked,
                "fallback": outcome.fallback,
                "error": outcome.error,
            }
            if outcome.reranked:
                stages["reranked"] = _ranking(outcome.nodes)
            nodes = outcome.nodes
        selector = EvidenceSelector(
            top_k=k,
            max_context_tokens=r.max_context_tokens,
            tokenizer=self.config.chunking.tokenizer,
        )
        selected = selector.select(nodes)
        chunks = [to_doc_chunk(n) for n in selected]
        trace = {
            "question": text,
            "collection": self.store.collection,
            "configured_strategy": r.strategy,
            "strategy": cands.strategy,
            "identifiers": cands.identifiers,
            "score_kind": cands.score_kind,
            "top_k": k,
            "source_kinds": list(source_kinds) if source_kinds else None,
            "stages": stages,
            "rerank": rerank,
            "selected": [c.chunk_id for c in chunks],
            "dropped": selector.dropped,
            "ms": round((time.perf_counter() - started) * 1000, 1),
        }
        return chunks, trace

    async def index(
        self, paths: Sequence[str | Path] | None = None, *, rebuild: bool = False
    ) -> IndexReport:
        """Index the corpus (``paths=None``: every corpus file, and documents that left the
        corpus are deactivated) or the given files and folders. Unchanged files are skipped."""
        if paths is None:
            files = discover(self.repo_root, self.config.corpus)
            missing: list[str] = []
        else:
            files = resolve_paths(self.repo_root, paths, self.config.corpus)
            missing = [
                str(p)
                for p in paths
                if not (Path(p) if Path(p).is_absolute() else self.repo_root / p).exists()
            ]
        return await self.indexer.index_files(
            files, rebuild=rebuild, prune=paths is None, missing=missing, root=self.repo_root
        )

    async def stats(self) -> dict[str, Any]:
        """Collection, active chunks and documents, last ``indexed_at`` (for ``/health``)."""
        return await self.store.stats()


def provider_env(settings: AssistSettings, base: Mapping[str, str] | None = None) -> dict[str, str]:
    """The environment providers read keys from, with the keys settings carry filled in."""
    env = dict(os.environ if base is None else base)
    for name, value in (
        ("OPENROUTER_API_KEY", settings.openrouter_api_key),
        ("OPENAI_API_KEY", settings.openai_api_key),
    ):
        if value and not env.get(name):
            env[name] = value
    return env


def _repo_root(settings: AssistSettings) -> Path:
    """The repo the config file sits in (``<repo>/configs/assist.yaml``), else the nearest
    folder holding ``pyproject.toml``."""
    root = settings.config_path.resolve().parent.parent
    if (root / "pyproject.toml").exists():
        return root
    from de_core.pipeline.sqlfiles import find_repo_root

    return find_repo_root()


def build_qdrant_client(config: AssistConfig, settings: AssistSettings) -> AsyncQdrantClient:
    q = config.qdrant
    if q.location == "memory":
        return AsyncQdrantClient(location=":memory:")
    if q.location == "path":
        return AsyncQdrantClient(path=str(Path(q.path or ".").expanduser()))
    if not settings.qdrant_url:
        raise ProviderConfigError("the assist profile needs QDRANT_URL (qdrant.location: server)")
    return AsyncQdrantClient(
        url=settings.qdrant_url, api_key=settings.qdrant_api_key, timeout=int(q.timeout_s)
    )


def build_doc_index(
    config: AssistConfig,
    settings: AssistSettings,
    *,
    qdrant_client: QdrantClient | AsyncQdrantClient | None = None,
    repo_root: Path | None = None,
    embedding: BaseEmbedding | None = None,
) -> DocIndex:
    """A ``DocIndex`` for the config's profile. ``qdrant_client`` overrides the configured one
    (tests pass ``QdrantClient(location=":memory:")``); ``embedding`` overrides the model."""
    root = repo_root or _repo_root(settings)
    env = provider_env(settings)
    cache_dir = None
    if config.embedding.cache_dir:
        cache = Path(config.embedding.cache_dir).expanduser()
        cache_dir = cache if cache.is_absolute() else root / cache
    model = embedding or build_embedding(config.embedding, cache_dir=cache_dir, env=env)
    client = qdrant_client or build_qdrant_client(config, settings)
    store = DocStore(client, config)
    scorer = build_scorer(config.reranker, env=env)
    reranker = Reranker(scorer, config.reranker) if scorer is not None else None
    return DocIndex(config, store, model, repo_root=root, reranker=reranker)
