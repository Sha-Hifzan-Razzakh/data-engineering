"""DocStore: one Qdrant collection per index fingerprint (policy-intel ``PolicyVectorStore``).

What it adds on top of the Qdrant client:

* schema ownership: the collection is created here with named dense + sparse vectors (IDF modifier
  on the sparse side, so BM25 works) and checked on every start, so 256-d vectors can never land
  in a 1536-d collection;
* embedding-space isolation: the collection records which model, dims and index fingerprint made
  its vectors (collection metadata, plus provenance on every chunk); :meth:`DocStore.ensure`
  refuses another space even when the sizes match;
* version lifecycle: chunks are written inactive, counted, then activated; activating a version
  deactivates the document's other versions in the same call (old versions stay, inactive, so a
  stored analysis can still be traced to the text it cited);
* native Qdrant filters, ``is_active`` always applied, ``source_kind`` on request;
* rebuilds without a gap: the name searches use is an alias over a physical collection, so
  ``--rebuild`` fills a new collection and switches the alias when it is complete.

Changed from policy-intel: points are written with the Qdrant client directly instead of
LlamaIndex's ``QdrantVectorStore`` (that wrapper needs an async client for async calls, and local
mode cannot share one in-memory store between a sync and an async client); the payload is flat
(SPEC section 6.3) and policy fields (publisher, audiences, source_scope) are gone.
"""

from __future__ import annotations

import logging
import uuid
import warnings
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from llama_index.core.schema import NodeWithScore, TextNode
from qdrant_client import AsyncQdrantClient, QdrantClient
from qdrant_client import models as qm

from de_assist.config import AssistConfig
from de_assist.store.sparse import BM25Encoder

log = logging.getLogger(__name__)

DENSE = "dense"
SPARSE = "sparse"

# ---- payload keys (SPEC section 6.3)
TEXT = "text"
DOC_KEY = "doc_key"
DOC_VERSION = "doc_version"
SOURCE_KIND = "source_kind"
SECTION = "section"
TITLE = "title"
COMMIT_SHA = "commit_sha"
INDEXED_AT = "indexed_at"
IS_ACTIVE = "is_active"
CHUNK_INDEX = "chunk_index"
TOKEN_COUNT = "token_count"
PAYLOAD_INDEXES = {
    DOC_KEY: qm.PayloadSchemaType.KEYWORD,
    DOC_VERSION: qm.PayloadSchemaType.KEYWORD,
    SOURCE_KIND: qm.PayloadSchemaType.KEYWORD,
    IS_ACTIVE: qm.PayloadSchemaType.BOOL,
}
_DISTANCE = {"cosine": qm.Distance.COSINE, "dot": qm.Distance.DOT, "euclid": qm.Distance.EUCLID}
# manifest keys that define the embedding space: a mismatch is refused
_SPACE_KEYS = ("embed_provider", "embed_model", "embed_dimensions", "embed_document_prefix")
PROVENANCE_KEYS = (*_SPACE_KEYS, "index_fingerprint")
"""Stamped on every chunk: which model and index made its vectors."""
_NS = uuid.UUID("0b6f3a52-7c1e-4d8a-9f43-2e5d8c1a7b90")


class CollectionSchemaError(RuntimeError):
    """The collection's vectors are not the ones this config needs."""


class EmbeddingSpaceMismatch(CollectionSchemaError):
    """The collection holds vectors from another embedding model or index."""


def chunk_id(doc_key: str, version: str, index: int) -> str:
    """Deterministic point id (Qdrant ids are UUIDs or integers)."""
    return str(uuid.uuid5(_NS, f"{doc_key}@{version}#{index}"))


@dataclass(frozen=True)
class ChunkRecord:
    """One chunk ready to write: its vectors and its payload (``text`` included)."""

    id: str
    dense: list[float]
    sparse: tuple[list[int], list[float]]
    payload: dict[str, Any]


@dataclass
class SearchFilters:
    source_kinds: Sequence[str] | None = None
    doc_keys: Sequence[str] | None = None
    include_inactive: bool = False
    """Debug only: also search retired versions."""


def build_filter(filters: SearchFilters | None = None) -> qm.Filter:
    f = filters or SearchFilters()
    must: list[qm.Condition] = []
    if not f.include_inactive:
        must.append(qm.FieldCondition(key=IS_ACTIVE, match=qm.MatchValue(value=True)))
    for key, values in ((SOURCE_KIND, f.source_kinds), (DOC_KEY, f.doc_keys)):
        if values:
            must.append(qm.FieldCondition(key=key, match=qm.MatchAny(any=list(values))))
    return qm.Filter(must=must)


def node_from_payload(payload: dict[str, Any], point_id: Any) -> TextNode:
    meta = {k: v for k, v in payload.items() if k != TEXT}
    return TextNode(id_=str(point_id), text=str(payload.get(TEXT, "")), metadata=meta)


class _AsyncFacade:
    """Lets a sync ``QdrantClient`` (tests, local mode) stand in for the async client: every
    method becomes a coroutine that calls it directly. Local mode is in-process, so nothing
    blocks for long; a server is always reached with ``AsyncQdrantClient``."""

    def __init__(self, client: QdrantClient) -> None:
        self._client = client

    def __getattr__(self, name: str) -> Any:
        attr = getattr(self._client, name)
        if not callable(attr):
            return attr

        async def call(*args: Any, **kwargs: Any) -> Any:
            return attr(*args, **kwargs)

        return call


def _match(key: str, value: Any) -> qm.FieldCondition:
    return qm.FieldCondition(key=key, match=qm.MatchValue(value=value))


class DocStore:
    def __init__(
        self,
        client: QdrantClient | AsyncQdrantClient | _AsyncFacade,
        config: AssistConfig,
        *,
        collection: str | None = None,
        physical: str | None = None,
    ) -> None:
        """``collection`` is the alias searches use; ``physical`` pins the collection writes go
        to (a rebuild in progress)."""
        self.client: Any = _AsyncFacade(client) if isinstance(client, QdrantClient) else client
        self.config = config
        self.collection = collection or config.collection_name
        self._physical = physical
        self.bm25 = BM25Encoder(config.qdrant.sparse)
        self._ready = physical is not None

    @property
    def target(self) -> str:
        """The collection reads and writes go to."""
        return self._physical or self.collection

    # ------------------------------------------------------------------ schema
    def _dense_params(self) -> qm.VectorParams:
        return qm.VectorParams(
            size=self.config.embedding.dimensions, distance=_DISTANCE[self.config.qdrant.distance]
        )

    async def _create_physical(self) -> str:
        stamp = datetime.now(UTC).strftime("%Y%m%d%H%M%S%f")
        name = f"{self.collection}__g{stamp}"
        log.info("creating collection %s (%s)", name, self.config.embedding.model)
        await self.client.create_collection(
            name,
            vectors_config={DENSE: self._dense_params()},
            sparse_vectors_config={SPARSE: qm.SparseVectorParams(modifier=qm.Modifier.IDF)},
            metadata=self.config.embedding_manifest(),
        )
        with warnings.catch_warnings():  # local mode warns that payload indexes are no-ops
            warnings.simplefilter("ignore")
            for key, schema in PAYLOAD_INDEXES.items():
                await self.client.create_payload_index(
                    name, field_name=key, field_schema=schema, wait=True
                )
        return name

    async def _alias_target(self) -> str | None:
        res = await self.client.get_aliases()
        for a in res.aliases:
            if a.alias_name == self.collection:
                return str(a.collection_name)
        return None

    async def ensure(self) -> None:
        """Create the collection (behind its alias) or check that it fits this config."""
        if self._ready:
            return
        if not await self.client.collection_exists(self.collection):
            physical = await self._create_physical()
            await self._point_alias(physical, old=None)
        else:
            await self._check_schema()
        self._ready = True

    async def _check_schema(self) -> None:
        info = await self.client.get_collection(self.collection)
        vectors = info.config.params.vectors
        sparse = info.config.params.sparse_vectors or {}
        actual = vectors.get(DENSE) if isinstance(vectors, dict) else None
        want = self._dense_params()
        size, dist = getattr(actual, "size", None), getattr(actual, "distance", None)
        if actual is None or SPARSE not in sparse or size != want.size or dist != want.distance:
            raise CollectionSchemaError(
                f"Collection '{self.collection}' is {size}-d/{dist} (sparse: {SPARSE in sparse})"
                f" but the config needs {want.size}-d/{want.distance} with dense + sparse vectors."
                " Use another collection name, or let it be derived from the index fingerprint."
            )
        stored = dict(getattr(info.config, "metadata", None) or {})
        if not stored:  # no collection metadata: compare with a stored chunk's provenance
            points, _ = await self.client.scroll(
                self.collection, limit=1, with_payload=list(_SPACE_KEYS)
            )
            stored = dict(points[0].payload or {}) if points else {}
        manifest = self.config.embedding_manifest()
        diff = {
            k: (stored[k], manifest[k])
            for k in _SPACE_KEYS
            if stored.get(k) is not None and stored[k] != manifest[k]
        }
        if diff:
            detail = ", ".join(f"{k}: stored {a!r} vs config {b!r}" for k, (a, b) in diff.items())
            raise EmbeddingSpaceMismatch(
                f"Collection '{self.collection}' holds vectors from another embedding space"
                f" ({detail}). Queries must be embedded by the model that embedded the documents."
            )

    async def _point_alias(self, physical: str, old: str | None) -> None:
        ops: list[Any] = []
        if old is not None:
            ops.append(
                qm.DeleteAliasOperation(delete_alias=qm.DeleteAlias(alias_name=self.collection))
            )
        ops.append(
            qm.CreateAliasOperation(
                create_alias=qm.CreateAlias(collection_name=physical, alias_name=self.collection)
            )
        )
        await self.client.update_collection_aliases(change_aliases_operations=ops)

    # ------------------------------------------------------------------ rebuild
    async def start_rebuild(self) -> DocStore:
        """A store writing to a new, empty physical collection; searches keep using the old one
        until :meth:`finish_rebuild`."""
        physical = await self._create_physical()
        return DocStore(self.client, self.config, collection=self.collection, physical=physical)

    async def finish_rebuild(self, staged: DocStore) -> None:
        """Point the alias at the staged collection, then drop the old one."""
        assert staged._physical is not None
        old = await self._alias_target()
        if old is None and await self.client.collection_exists(self.collection):
            # a plain collection holds the name (made outside this store): it has to go first
            await self.client.delete_collection(self.collection)
        await self._point_alias(staged._physical, old=old)
        if old is not None and old != staged._physical:
            await self.client.delete_collection(old)
        self._ready = True

    async def abort_rebuild(self, staged: DocStore) -> None:
        if staged._physical is not None:
            await self.client.delete_collection(staged._physical)

    # ------------------------------------------------------------------ writes
    async def upsert(self, records: Sequence[ChunkRecord], batch: int = 64) -> None:
        for i in range(0, len(records), batch):
            points = [
                qm.PointStruct(
                    id=r.id,
                    vector={
                        DENSE: r.dense,
                        SPARSE: qm.SparseVector(indices=r.sparse[0], values=r.sparse[1]),
                    },
                    payload=r.payload,
                )
                for r in records[i : i + batch]
            ]
            await self.client.upsert(self.target, points=points, wait=True)

    async def activate_version(self, doc_key: str, version: str) -> None:
        """This version on, every other version of the document off, in one request."""
        key, ver = _match(DOC_KEY, doc_key), _match(DOC_VERSION, version)
        await self.client.batch_update_points(
            self.target,
            wait=True,
            update_operations=[
                qm.SetPayloadOperation(
                    set_payload=qm.SetPayload(
                        payload={IS_ACTIVE: True}, filter=qm.Filter(must=[key, ver])
                    )
                ),
                qm.SetPayloadOperation(
                    set_payload=qm.SetPayload(
                        payload={IS_ACTIVE: False},
                        filter=qm.Filter(must=[key], must_not=[ver]),
                    )
                ),
            ],
        )

    async def deactivate_document(self, doc_key: str) -> None:
        await self.client.set_payload(
            self.target,
            payload={IS_ACTIVE: False},
            points=qm.Filter(must=[_match(DOC_KEY, doc_key)]),
            wait=True,
        )

    async def delete_version(self, doc_key: str, version: str) -> None:
        flt = qm.Filter(must=[_match(DOC_KEY, doc_key), _match(DOC_VERSION, version)])
        await self.client.delete(
            self.target, points_selector=qm.FilterSelector(filter=flt), wait=True
        )

    # ------------------------------------------------------------------ reads
    async def count(
        self, *, doc_key: str | None = None, version: str | None = None, active: bool | None = None
    ) -> int:
        must: list[qm.Condition] = []
        if doc_key is not None:
            must.append(_match(DOC_KEY, doc_key))
        if version is not None:
            must.append(_match(DOC_VERSION, version))
        if active is not None:
            must.append(_match(IS_ACTIVE, active))
        res = await self.client.count(self.target, count_filter=qm.Filter(must=must), exact=True)
        return int(res.count)

    async def active_version(self, doc_key: str) -> str | None:
        points, _ = await self.client.scroll(
            self.target,
            limit=1,
            with_payload=[DOC_VERSION],
            scroll_filter=qm.Filter(must=[_match(DOC_KEY, doc_key), _match(IS_ACTIVE, True)]),
        )
        return str(points[0].payload[DOC_VERSION]) if points else None

    async def documents(self) -> dict[str, dict[str, Any]]:
        """doc_key -> {active_version, versions, chunks, source_kind, indexed_at} (payload only)."""
        out: dict[str, dict[str, Any]] = {}
        offset = None
        keys = [DOC_KEY, DOC_VERSION, IS_ACTIVE, SOURCE_KIND, INDEXED_AT]
        while True:
            points, offset = await self.client.scroll(
                self.target, limit=512, offset=offset, with_payload=keys, with_vectors=False
            )
            for p in points:
                pl = p.payload or {}
                d = out.setdefault(
                    pl[DOC_KEY],
                    {
                        "active_version": None,
                        "versions": set(),
                        "chunks": 0,
                        "active_chunks": 0,
                        "source_kind": pl.get(SOURCE_KIND),
                        "indexed_at": None,
                    },
                )
                d["versions"].add(pl[DOC_VERSION])
                d["chunks"] += 1
                if pl.get(IS_ACTIVE):
                    d["active_version"] = pl[DOC_VERSION]
                    d["active_chunks"] += 1
                    d["indexed_at"] = max(d["indexed_at"] or "", pl.get(INDEXED_AT) or "") or None
            if offset is None:
                break
        for d in out.values():
            d["versions"] = sorted(d["versions"])
        return out

    async def stats(self) -> dict[str, Any]:
        """For ``/health``: collection, active chunks and documents, last ``indexed_at``."""
        if not await self.client.collection_exists(self.collection):
            return {"collection": self.collection, "exists": False, "chunks": 0, "documents": 0}
        docs = await self.documents()
        active = [d for d in docs.values() if d["active_version"]]
        last = max((d["indexed_at"] for d in active if d["indexed_at"]), default=None)
        return {
            "collection": self.collection,
            "physical": await self._alias_target(),
            "exists": True,
            "chunks": sum(d["active_chunks"] for d in active),
            "documents": len(active),
            "last_indexed_at": last,
        }

    async def dense_search(
        self, vector: list[float], limit: int, flt: qm.Filter
    ) -> list[NodeWithScore]:
        res = await self.client.query_points(
            self.target,
            query=vector,
            using=DENSE,
            query_filter=flt,
            limit=limit,
            with_payload=True,
        )
        return self._to_nodes(res.points)

    async def sparse_search(self, question: str, limit: int, flt: qm.Filter) -> list[NodeWithScore]:
        indices, values = self.bm25.encode_query(question)
        if not indices:
            return []
        res = await self.client.query_points(
            self.target,
            query=qm.SparseVector(indices=indices, values=values),
            using=SPARSE,
            query_filter=flt,
            limit=limit,
            with_payload=True,
        )
        return self._to_nodes(res.points)

    @staticmethod
    def _to_nodes(points: Sequence[Any]) -> list[NodeWithScore]:
        return [
            NodeWithScore(node=node_from_payload(dict(p.payload or {}), p.id), score=float(p.score))
            for p in points
        ]


__all__ = [
    "ChunkRecord",
    "CollectionSchemaError",
    "DocStore",
    "EmbeddingSpaceMismatch",
    "SearchFilters",
    "build_filter",
    "chunk_id",
    "node_from_payload",
]
