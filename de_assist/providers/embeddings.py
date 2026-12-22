"""Embedding models: config -> a LlamaIndex ``BaseEmbedding`` (policy-intel ``PolicyEmbedding``).

Every model is wrapped in :class:`AssistEmbedding`, which adds what the integrations don't do
uniformly:

* query / document prefixes (E5, nomic and Qwen3 embeddings need them; forgetting them silently
  costs recall);
* a dimension check on the first vector, so a model swap can never write vectors of another
  size into a collection;
* an optional on-disk cache of DOCUMENT embeddings keyed by model + prefix + text, so
  re-indexing the same chunks never pays twice.

:class:`HashEmbedding` is the offline fake: a hashed bag of words, deterministic, no network.
"""

from __future__ import annotations

import hashlib
import json
import math
import sqlite3
import threading
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from llama_index.core.base.embeddings.base import BaseEmbedding
from pydantic import PrivateAttr

from de_assist.config import EmbeddingConfig
from de_assist.providers._common import api_key, require, words


class EmbeddingDimensionMismatch(RuntimeError):
    """The model returned vectors of another size than the config says."""


class EmbeddingCache:
    """Tiny SQLite key-value store: sha256(namespace + text) -> JSON vector."""

    def __init__(self, path: str | Path, namespace: str) -> None:
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.namespace = namespace
        self._db = sqlite3.connect(str(path), check_same_thread=False)
        self._db.execute("CREATE TABLE IF NOT EXISTS emb (k TEXT PRIMARY KEY, v TEXT NOT NULL)")
        self._lock = threading.Lock()

    def _key(self, text: str) -> str:
        return hashlib.sha256(f"{self.namespace}\x00{text}".encode()).hexdigest()

    def get_many(self, texts: list[str]) -> dict[int, list[float]]:
        keys = [self._key(t) for t in texts]
        found: dict[str, list[float]] = {}
        with self._lock:
            for i in range(0, len(keys), 500):
                part = keys[i : i + 500]
                marks = ",".join("?" * len(part))
                rows = self._db.execute(f"SELECT k, v FROM emb WHERE k IN ({marks})", part)
                found.update({k: json.loads(v) for k, v in rows})
        return {i: found[k] for i, k in enumerate(keys) if k in found}

    def put_many(self, texts: list[str], vectors: list[list[float]]) -> None:
        with self._lock:
            self._db.executemany(
                "INSERT OR REPLACE INTO emb (k, v) VALUES (?, ?)",
                [(self._key(t), json.dumps(v)) for t, v in zip(texts, vectors, strict=True)],
            )
            self._db.commit()

    def close(self) -> None:
        with self._lock:
            self._db.close()


class AssistEmbedding(BaseEmbedding):
    """Prefixes, dimension check and document cache around any LlamaIndex embedding."""

    query_prefix: str = ""
    document_prefix: str = ""
    dimensions: int = 0
    _inner: BaseEmbedding = PrivateAttr()
    _cache: EmbeddingCache | None = PrivateAttr(default=None)
    _checked: bool = PrivateAttr(default=False)

    def __init__(
        self,
        inner: BaseEmbedding,
        *,
        model_name: str,
        dimensions: int,
        query_prefix: str = "",
        document_prefix: str = "",
        batch_size: int = 64,
        cache: EmbeddingCache | None = None,
    ) -> None:
        super().__init__(  # type: ignore[call-arg]  # pydantic fields of this subclass
            model_name=model_name,
            embed_batch_size=batch_size,
            dimensions=dimensions,
            query_prefix=query_prefix,
            document_prefix=document_prefix,
        )
        self._inner, self._cache = inner, cache

    @classmethod
    def class_name(cls) -> str:
        return "AssistEmbedding"

    @property
    def inner(self) -> BaseEmbedding:
        return self._inner

    def _check(self, vectors: list[list[float]]) -> list[list[float]]:
        if vectors and not self._checked:
            if len(vectors[0]) != self.dimensions:
                raise EmbeddingDimensionMismatch(
                    f"'{self.model_name}' returned {len(vectors[0])}-d vectors; "
                    f"the config says {self.dimensions}"
                )
            self._checked = True
        return vectors

    # ---- queries
    def _get_query_embedding(self, query: str) -> list[float]:
        return self._check([self._inner.get_query_embedding(self.query_prefix + query)])[0]

    async def _aget_query_embedding(self, query: str) -> list[float]:
        vector = await self._inner.aget_query_embedding(self.query_prefix + query)
        return self._check([vector])[0]

    # ---- documents
    def _prepared(self, texts: list[str]) -> list[str]:
        return [self.document_prefix + t for t in texts]

    def _get_text_embedding(self, text: str) -> list[float]:
        return self._get_text_embeddings([text])[0]

    def _get_text_embeddings(self, texts: list[str]) -> list[list[float]]:
        hits = self._cache.get_many(texts) if self._cache else {}
        missing = [i for i in range(len(texts)) if i not in hits]
        if missing:
            todo = [texts[i] for i in missing]
            vectors = self._check(self._inner.get_text_embedding_batch(self._prepared(todo)))
            if self._cache:
                self._cache.put_many(todo, vectors)
            hits.update(dict(zip(missing, vectors, strict=True)))
        return [hits[i] for i in range(len(texts))]

    async def _aget_text_embeddings(self, texts: list[str]) -> list[list[float]]:
        hits = self._cache.get_many(texts) if self._cache else {}
        missing = [i for i in range(len(texts)) if i not in hits]
        if missing:
            todo = [texts[i] for i in missing]
            raw = await self._inner.aget_text_embedding_batch(self._prepared(todo))
            vectors = self._check(raw)
            if self._cache:
                self._cache.put_many(todo, vectors)
            hits.update(dict(zip(missing, vectors, strict=True)))
        return [hits[i] for i in range(len(texts))]

    async def _aget_text_embedding(self, text: str) -> list[float]:
        return (await self._aget_text_embeddings([text]))[0]


class HashEmbedding(BaseEmbedding):
    """Deterministic hashed bag of words -> unit vector: shared vocabulary gives a high cosine.
    For tests and offline dry runs only."""

    dimensions: int = 256

    @classmethod
    def class_name(cls) -> str:
        return "HashEmbedding"

    def _vec(self, text: str) -> list[float]:
        vec = [0.0] * self.dimensions
        for w in words(text):
            vec[int(hashlib.md5(w.encode()).hexdigest(), 16) % self.dimensions] += 1.0
        norm = math.sqrt(sum(v * v for v in vec)) or 1.0
        return [v / norm for v in vec]

    def _get_query_embedding(self, query: str) -> list[float]:
        return self._vec(query)

    async def _aget_query_embedding(self, query: str) -> list[float]:
        return self._vec(query)

    def _get_text_embedding(self, text: str) -> list[float]:
        return self._vec(text)


def _inner_model(cfg: EmbeddingConfig, env: Mapping[str, str] | None) -> BaseEmbedding:
    dims = cfg.dimensions if cfg.send_dimensions else None
    options: dict[str, Any] = dict(cfg.options)
    if cfg.provider == "fake":
        return HashEmbedding(
            model_name=cfg.model, dimensions=cfg.dimensions, embed_batch_size=cfg.batch_size
        )
    if cfg.provider == "openai":
        mod = require("llama_index.embeddings.openai")
        model: BaseEmbedding = mod.OpenAIEmbedding(
            model=cfg.model,
            dimensions=dims,
            api_key=api_key(cfg.resolved_key_env, provider="openai", env=env),
            api_base=cfg.base_url,
            timeout=cfg.timeout_s,
            embed_batch_size=cfg.batch_size,
            **options,
        )
        return model
    # openai_like: TEI, Ollama /v1, vLLM, LiteLLM, LM Studio ...; a local server needs no key
    mod = require(
        "llama_index.embeddings.openai_like", package="llama-index-embeddings-openai-like"
    )
    key = api_key(cfg.resolved_key_env, provider="openai_like", required=False, env=env)
    like: BaseEmbedding = mod.OpenAILikeEmbedding(
        model_name=cfg.model,
        api_base=cfg.base_url,
        dimensions=dims,
        api_key=key or "not-needed",
        timeout=cfg.timeout_s,
        embed_batch_size=cfg.batch_size,
        **options,
    )
    return like


def cache_namespace(cfg: EmbeddingConfig) -> str:
    return json.dumps(
        {
            "p": cfg.provider,
            "m": cfg.model,
            "d": cfg.dimensions,
            "s": cfg.send_dimensions,
            "dp": cfg.document_prefix,
            "o": cfg.options,
        },
        sort_keys=True,
    )


def build_embedding(
    cfg: EmbeddingConfig,
    *,
    cache_dir: str | Path | None = None,
    inner: BaseEmbedding | None = None,
    env: Mapping[str, str] | None = None,
) -> AssistEmbedding:
    """The configured model, wrapped. The fake never uses the cache (it costs nothing)."""
    cache = None
    if cache_dir and cfg.cache and cfg.provider != "fake":
        directory = Path(cache_dir).expanduser()
        cache = EmbeddingCache(directory / "embeddings.sqlite", cache_namespace(cfg))
    return AssistEmbedding(
        inner or _inner_model(cfg, env),
        model_name=cfg.model,
        dimensions=cfg.dimensions,
        query_prefix=cfg.query_prefix,
        document_prefix=cfg.document_prefix,
        batch_size=cfg.batch_size,
        cache=cache,
    )


__all__ = [
    "AssistEmbedding",
    "EmbeddingCache",
    "EmbeddingDimensionMismatch",
    "HashEmbedding",
    "build_embedding",
]
