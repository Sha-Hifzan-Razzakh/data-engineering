"""Assist configuration: ``configs/assist.yaml`` -> a validated :class:`AssistConfig`.

The file has a ``base`` section shared by every profile and one entry per profile under
``profiles`` (``default``: OpenRouter + OpenAI embeddings + a Qdrant server; ``offline``: hash
embeddings, the evidence-echo LLM and Qdrant in local mode). The profile comes from
``AssistSettings.profile`` (``ASSIST_PROFILE``). Every field has a default here, so a missing
file still yields a working config: the wheel ships no YAML, the repo does.

Secrets never live in the config: providers name the environment variable that holds their key
(``api_key_env``), so :meth:`AssistConfig.config_hash` can be stamped on every analysis.

Two digests come out of it (policy-intel ``rag_core.config``):

* ``index_fingerprint``: everything that changes STORED vectors (embedding space, reader and
  chunking, sparse encoder). It names the Qdrant collection, so changing only query-time settings
  never re-embeds anything.
* ``config_hash``: everything that can change an answer. Stored on ``assist.analysis``.
"""

from __future__ import annotations

import copy
import hashlib
import json
import re
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator

from de_assist.settings import PROFILES, AssistSettings
from de_assist.types import SourceKind

OPENROUTER_BASE = "https://openrouter.ai/api/v1"
COLLECTION_RE = r"^[A-Za-z0-9_-]{1,64}$"
EMBED_METADATA_KEYS = ("doc_key", "section", "source_kind")


class ConfigError(ValueError):
    """The YAML is missing a profile or holds an invalid value."""


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


def _digest(payload: Any, n: int = 64) -> str:
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(raw.encode()).hexdigest()[:n]


# --------------------------------------------------------------------------- providers
LLMProvider = Literal["openrouter", "openai_like", "fake"]
EmbeddingProvider = Literal["openai", "openai_like", "fake"]


class LLMConfig(_Strict):
    """A chat model. ``openrouter`` is ``openai_like`` with OpenRouter's URL and key preset."""

    provider: LLMProvider = "fake"
    model: str = "evidence-echo"
    base_url: str | None = None
    api_key_env: str | None = None
    temperature: float | None = 0.0
    max_output_tokens: int = Field(default=2048, ge=16, le=32000)
    timeout_s: float = Field(default=120.0, gt=0)
    json_mode: bool = True
    context_window: int = Field(default=128_000, ge=1024)
    options: dict[str, Any] = Field(default_factory=dict)
    """Extra keyword arguments for the LlamaIndex class (``additional_kwargs`` and so on)."""
    input_price_per_1m_tokens: float | None = None
    output_price_per_1m_tokens: float | None = None

    @model_validator(mode="after")
    def _check(self) -> LLMConfig:
        if self.provider == "openai_like" and not self.base_url:
            raise ValueError("llm provider openai_like requires base_url")
        return self

    @property
    def resolved_base_url(self) -> str | None:
        if self.provider == "openrouter":
            return self.base_url or OPENROUTER_BASE
        return self.base_url

    @property
    def resolved_key_env(self) -> str | None:
        if self.provider == "openrouter":
            return self.api_key_env or "OPENROUTER_API_KEY"
        return self.api_key_env


class EmbeddingConfig(_Strict):
    provider: EmbeddingProvider = "fake"
    model: str = "hash-bow-256"
    dimensions: int = Field(default=256, gt=0, le=8192)
    send_dimensions: bool = False
    """Pass ``dimensions`` to the API (Matryoshka models such as text-embedding-3-*)."""
    query_prefix: str = ""
    document_prefix: str = ""
    """Changes stored vectors, so it is part of the index fingerprint."""
    batch_size: int = Field(default=64, ge=1, le=2048)
    timeout_s: float = Field(default=30.0, gt=0)
    base_url: str | None = None
    api_key_env: str | None = None
    options: dict[str, Any] = Field(default_factory=dict)
    cache: bool = True
    """Cache document embeddings on disk (``cache_dir``), so re-indexing never pays twice."""
    cache_dir: str | None = "~/.cache/de_assist"
    """Where the cache lives (``~`` expanded; relative paths are under the repo root)."""
    price_per_1m_tokens: float | None = None

    @model_validator(mode="after")
    def _check(self) -> EmbeddingConfig:
        if self.provider == "openai_like" and not self.base_url:
            raise ValueError("embedding provider openai_like requires base_url")
        return self

    @property
    def resolved_key_env(self) -> str | None:
        if self.provider == "openai":
            return self.api_key_env or "OPENAI_API_KEY"
        return self.api_key_env


# --------------------------------------------------------------------------- store
class SparseConfig(_Strict):
    """BM25 term weights computed in ``de_assist.store.sparse``; IDF applied by Qdrant."""

    encoder: Literal["bm25-assist-v1"] = "bm25-assist-v1"
    k1: float = Field(default=1.2, gt=0)
    b: float = Field(default=0.75, ge=0, le=1)
    avg_doc_tokens: int = Field(default=250, ge=10)


class QdrantConfig(_Strict):
    """Where the document chunks live. The URL and key come from the environment (settings)."""

    location: Literal["server", "memory", "path"] = "server"
    """``server``: ``QDRANT_URL``; ``memory``: in-process local mode; ``path``: on disk."""
    path: str | None = None
    collection_prefix: str = Field(default="assist", pattern=r"^[a-z][a-z0-9_]{0,15}$")
    collection: str | None = Field(default=None, pattern=COLLECTION_RE)
    """Omit to derive it from the index fingerprint (recommended)."""
    distance: Literal["cosine", "dot", "euclid"] = "cosine"
    timeout_s: float = Field(default=30.0, gt=0)
    sparse: SparseConfig = SparseConfig()

    @model_validator(mode="after")
    def _check(self) -> QdrantConfig:
        if self.location == "path" and not self.path:
            raise ValueError("qdrant location path requires path")
        return self


# --------------------------------------------------------------------------- retrieval
class RetrievalConfig(_Strict):
    strategy: Literal["dense", "sparse", "hybrid", "routed"] = "hybrid"
    """``routed`` is dense except identifier questions, which go to sparse."""
    route_identifiers: bool = True
    """dense / hybrid too: a question naming a table, DAG, pipeline, run or rule id goes to BM25."""
    fusion: Literal["rrf", "relative_score"] = "rrf"
    rrf_k: int = Field(default=60, ge=1)
    alpha: float = Field(default=0.5, ge=0, le=1)
    """relative_score: weight of the dense side."""
    top_k: int = Field(default=8, ge=1)
    max_top_k: int = Field(default=20, ge=1)
    candidate_k: int = Field(default=30, ge=1)
    """The candidate window: chunks each side retrieves before fusion, reranking and selection."""
    dense_score_threshold: float | None = None
    max_context_tokens: int = Field(default=6000, ge=200)

    @model_validator(mode="after")
    def _check(self) -> RetrievalConfig:
        if self.top_k > self.max_top_k:
            raise ValueError("retrieval.top_k cannot exceed retrieval.max_top_k")
        if self.candidate_k < self.top_k:
            raise ValueError("retrieval.candidate_k must be at least top_k")
        return self


class RerankerConfig(_Strict):
    enabled: bool = False
    provider: Literal["http", "fake"] | None = None
    model: str | None = None
    url: str | None = None
    """http: a Cohere / Jina / vLLM style ``/rerank`` endpoint."""
    api_key_env: str | None = None
    candidates: int = Field(default=20, ge=2, le=200)
    score_threshold: float | None = None
    score_transform: Literal["none", "sigmoid"] = "none"
    timeout_s: float = Field(default=30.0, gt=0)
    on_error: Literal["fallback", "fail"] = "fallback"

    @model_validator(mode="after")
    def _check(self) -> RerankerConfig:
        if self.enabled:
            if self.provider is None:
                raise ValueError("reranker.enabled requires provider")
            if self.provider == "http" and not (self.url and self.model):
                raise ValueError("reranker provider http requires url and model")
        return self


class ChunkingConfig(_Strict):
    chunk_size: int = Field(default=600, ge=50, le=8000)
    """Target chunk size in tokens."""
    overlap: int = Field(default=80, ge=0)
    min_tokens: int = Field(default=20, ge=0)
    """Smaller sections are carried into the next chunk instead of standing alone."""
    tokenizer: Literal["tiktoken", "words"] = "tiktoken"
    """``words`` estimates tokens from words: no download, so the offline profile uses it."""
    embed_metadata_keys: list[str] = Field(default_factory=lambda: ["doc_key", "section"])
    """Metadata written above the chunk text in what is embedded (dense and BM25)."""

    @model_validator(mode="after")
    def _check(self) -> ChunkingConfig:
        if self.overlap >= self.chunk_size:
            raise ValueError("chunking.overlap must be smaller than chunking.chunk_size")
        unknown = set(self.embed_metadata_keys) - set(EMBED_METADATA_KEYS)
        if unknown:
            raise ValueError(
                f"chunking.embed_metadata_keys: unknown {sorted(unknown)}; "
                f"allowed {list(EMBED_METADATA_KEYS)}"
            )
        return self


# --------------------------------------------------------------------------- corpus
class CorpusGroup(_Strict):
    source_kind: SourceKind
    globs: list[str]


def _default_corpus() -> list[CorpusGroup]:
    # First group that matches wins, so the narrow globs come first (runbooks before docs/e1/**).
    return [
        CorpusGroup(source_kind="runbook", globs=["docs/e1/runbooks/**/*.md"]),
        CorpusGroup(source_kind="guide", globs=["docs/guide/**/*.md", "README.md"]),
        CorpusGroup(
            source_kind="contract", globs=["contracts/**/*.yaml", "specs/**/contract.yaml"]
        ),
        CorpusGroup(source_kind="dag", globs=["airflow/config/dags/*.yaml"]),
        CorpusGroup(
            source_kind="spec",
            globs=["specs/**/*.yaml", "specs/**/*.md", "docs/**/SPEC*.md", "docs/e1/**/*.md"],
        ),
    ]


class CorpusConfig(_Strict):
    include: list[CorpusGroup] = Field(default_factory=_default_corpus)
    exclude: list[str] = Field(
        default_factory=lambda: ["**/images/**", "**/node_modules/**", "**/.*/**", "**/_build/**"]
    )
    max_file_bytes: int = Field(default=1_000_000, ge=1)
    """Bigger files are generated output, not prose: skipped."""


# --------------------------------------------------------------------------- answer, planner
class AnswerConfig(_Strict):
    prompt_version: str = "answer.v1"
    prompt_rows: int = Field(default=50, ge=1)
    """Rows per D / M item shown to the model."""
    store_rows: int = Field(default=500, ge=1)
    """Rows per source kept in ``assist.analysis_source``."""
    strict_citations: bool = True
    """An answer without one valid citation becomes ``no_answer``."""
    doc_chars: int = Field(default=2000, ge=100)
    """Characters of each S passage shown to the model."""


class PlannerConfig(_Strict):
    prompt_version: str = "plan.v1"
    max_steps: int = Field(default=6, ge=1, le=20)
    fallback_to_rules: bool = True
    """When the planner LLM fails or returns nothing valid, use the rule-based planner."""


class AnalyticsConfig(_Strict):
    allow_recipe_runs: bool = True
    """Default for ``/ask``: may the agent run a recipe when no stored result fits."""


# --------------------------------------------------------------------------- model-written SQL
#: What model-written SQL may read by default: the business marts and the run history. Never
#: src, bronze, silver, quarantine, assist or gov unless an entry names them.
DEFAULT_SQL_ALLOW = (
    "gold.*",
    "analytics.*",
    "ctl.pipeline",
    "ctl.pipeline_entity",
    "ctl.run",
    "ctl.step_log",
    "ctl.watermark",
    "ctl.reconciliation",
    "ctl.observation",
    "ctl.match_metrics",
)
#: Functions model-written SQL may not call (glob patterns, case-insensitive): sleeping, files,
#: large objects, other connections, settings, locks, transaction ids, sequences, and the XML
#: helpers that run a query given as text (they would read around the allow-list).
DEFAULT_SQL_DENY_FUNCTIONS = (
    "pg_sleep*",
    "pg_read_*",
    "pg_ls_*",
    "pg_stat_file",
    "pg_file_*",
    "lo_*",
    "dblink*",
    "set_config",
    "current_setting",
    "pg_terminate_backend",
    "pg_cancel_backend",
    "pg_reload_conf",
    "pg_rotate_logfile",
    "pg_advisory*",
    "pg_try_advisory*",
    "txid_*",
    "pg_current_xact_id*",
    "pg_export_snapshot",
    "pg_notify",
    "nextval",
    "setval",
    "currval",
    "lastval",
    "query_to_*",
    "cursor_to_*",
    "table_to_*",
    "schema_to_*",
    "database_to_*",
    "pg_*",
)
_SQL_ALLOW_ENTRY = re.compile(r"^[a-z_][a-z0-9_]*\.(\*|[a-z_][a-z0-9_]*)$")
SYSTEM_SCHEMAS = frozenset({"pg_catalog", "information_schema", "pg_toast"})


class SqlConfig(_Strict):
    """Model-written SQL (SPEC section 16): off by default; ``ASSIST_FREE_SQL=true`` turns it on.

    When no named query or recipe fits a question, the planner may ask the SQL model for one
    read-only query over the tables of ``allow``; it is checked (``de_assist.sql.validate``) and
    run like a named query (read-only, statement timeout, PII masked, time-stamped).
    """

    enabled: bool = False
    allow: list[str] = Field(default_factory=lambda: list(DEFAULT_SQL_ALLOW))
    """``schema.table`` or ``schema.*``; system catalogs are never readable, whatever it says."""
    limit: int = Field(default=500, ge=1, le=5000)
    """Rows a query returns at most (the executor reads one more to see whether it was cut)."""
    prompt_version: str = "sql.v1"
    max_attempts: int = Field(default=2, ge=1, le=5)
    """Tries per question: the first, then repairs with the database error or the rejection."""
    deny_functions: list[str] = Field(default_factory=lambda: list(DEFAULT_SQL_DENY_FUNCTIONS))
    schema_ttl_s: int = Field(default=600, ge=0)
    """How long the schema context the model sees is cached per process (0: never cached)."""
    llm: LLMConfig | None = None
    """Model that writes the SQL; none uses the planner model."""

    @model_validator(mode="after")
    def _check(self) -> SqlConfig:
        bad = [a for a in self.allow if not _SQL_ALLOW_ENTRY.match(a)]
        if bad:
            raise ValueError(f"sql.allow: use schema.table or schema.* (lower case): {bad}")
        system = [a for a in self.allow if a.split(".", 1)[0] in SYSTEM_SCHEMAS]
        if system or any(a.startswith("pg_") for a in self.allow):
            raise ValueError(f"sql.allow: system catalogs are never readable: {system}")
        return self


# --------------------------------------------------------------------------- the config
class AssistConfig(_Strict):
    profile: str = "offline"
    llm: LLMConfig = LLMConfig()
    planner_llm: LLMConfig | None = None
    """Model for the planner; none uses ``llm``."""
    embedding: EmbeddingConfig = EmbeddingConfig()
    qdrant: QdrantConfig = QdrantConfig(location="memory")
    retrieval: RetrievalConfig = RetrievalConfig()
    reranker: RerankerConfig = RerankerConfig()
    chunking: ChunkingConfig = ChunkingConfig(tokenizer="words")
    corpus: CorpusConfig = CorpusConfig()
    answer: AnswerConfig = AnswerConfig()
    planner: PlannerConfig = PlannerConfig()
    analytics: AnalyticsConfig = AnalyticsConfig()
    sql: SqlConfig = SqlConfig()

    @property
    def planner_model(self) -> LLMConfig:
        return self.planner_llm or self.llm

    @property
    def sql_model(self) -> LLMConfig:
        """The model that writes SQL: ``sql.llm``, else the planner model."""
        return self.sql.llm or self.planner_model

    def config_hash(self) -> str:
        """sha256 of the resolved config. It holds no secrets: keys are read from the environment
        variables it names, and the Qdrant URL comes from settings."""
        return _digest(self.model_dump(mode="json"))

    def index_fingerprint(self) -> str:
        """Digest of everything that changes stored vectors (12 hex)."""
        from de_assist.ingestion.reader import READER_VERSION
        from de_assist.ingestion.tokens import get_tokenizer

        e, c, q = self.embedding, self.chunking, self.qdrant
        return _digest(
            {
                "embedding": {
                    "provider": e.provider,
                    "model": e.model,
                    "dimensions": e.dimensions,
                    "send_dimensions": e.send_dimensions,
                    "document_prefix": e.document_prefix,
                    "options": e.options,
                },
                "reader": READER_VERSION,
                "chunking": c.model_dump(mode="json"),
                # tiktoken falls back to a word estimate when its file cannot be fetched; the two
                # chunk differently, so they are different indexes, never one collection
                "tokenizer_effective": get_tokenizer(c.tokenizer).name,
                "distance": q.distance,
                "sparse": q.sparse.model_dump(mode="json"),
            },
            12,
        )

    @property
    def collection_name(self) -> str:
        """``<prefix>__<model slug>__<dims>__<fingerprint>``: the model is in the name so people
        can see which embedding space a collection holds."""
        if self.qdrant.collection:
            return self.qdrant.collection
        e = self.embedding
        tail = f"__{e.dimensions}__{self.index_fingerprint()}"
        room = 64 - len(self.qdrant.collection_prefix) - 2 - len(tail)
        return f"{self.qdrant.collection_prefix}__{model_slug(e.provider, e.model, room)}{tail}"

    def embedding_manifest(self) -> dict[str, Any]:
        """What a collection's vectors were made with: stored as collection metadata and on every
        chunk, and checked before the store reads or writes the collection."""
        e = self.embedding
        return {
            "embed_provider": e.provider,
            "embed_model": e.model,
            "embed_dimensions": e.dimensions,
            "embed_document_prefix": e.document_prefix,
            "index_fingerprint": self.index_fingerprint(),
            "distance": self.qdrant.distance,
        }


def model_slug(provider: str, model: str, limit: int = 36) -> str:
    """openai + text-embedding-3-small -> openai_text_embedding_3_small; BAAI/bge-m3 -> bge_m3."""
    name = model.rsplit("/", 1)[-1].lower()
    raw = f"{provider}_{name}" if provider == "openai" else name
    slug = re.sub(r"[^a-z0-9]+", "_", raw).strip("_")
    return slug[: max(limit, 1)].rstrip("_") or "model"


# --------------------------------------------------------------------------- loading
def _default_profiles() -> dict[str, dict[str, Any]]:
    """Built-in profiles, used when the YAML is absent; configs/assist.yaml spells out the same."""
    return {
        "default": {
            "llm": {
                "provider": "openrouter",
                "model": "z-ai/glm-5.3",
                "input_price_per_1m_tokens": 0.07,
                "output_price_per_1m_tokens": 1.40,
                "options": {
                    "additional_kwargs": {
                        "extra_body": {
                            "provider": {"require_parameters": True, "data_collection": "deny"},
                            "reasoning": {"effort": "low", "exclude": True},
                        }
                    }
                },
            },
            "embedding": {
                "provider": "openai",
                "model": "text-embedding-3-small",
                "dimensions": 1536,
                "price_per_1m_tokens": 0.02,
            },
            "qdrant": {"location": "server"},
            "chunking": {"tokenizer": "tiktoken"},
        },
        "offline": {
            "llm": {"provider": "fake", "model": "evidence-echo"},
            "embedding": {"provider": "fake", "model": "hash-bow-256", "dimensions": 256},
            "qdrant": {"location": "memory"},
            "chunking": {"tokenizer": "words"},
        },
    }


def deep_merge(base: dict[str, Any], patch: dict[str, Any]) -> dict[str, Any]:
    """``patch`` merged into a copy of ``base``; nested mappings merge, everything else replaces."""
    out = copy.deepcopy(base)
    for key, value in patch.items():
        if isinstance(value, dict) and isinstance(out.get(key), dict):
            out[key] = deep_merge(out[key], value)
        else:
            out[key] = copy.deepcopy(value)
    return out


def config_from_mapping(data: dict[str, Any], profile: str) -> AssistConfig:
    """``base`` deep-merged with ``profiles[profile]``, validated."""
    unknown = set(data) - {"base", "profiles"}
    if unknown:
        raise ConfigError(f"assist config: unknown top-level keys {sorted(unknown)}")
    profiles = data.get("profiles") or {}
    if profile not in profiles:
        raise ConfigError(f"assist config has no profile {profile!r} (has {sorted(profiles)})")
    merged = deep_merge(data.get("base") or {}, profiles[profile] or {})
    merged["profile"] = profile
    try:
        return AssistConfig.model_validate(merged)
    except ValueError as exc:
        raise ConfigError(f"assist config, profile {profile!r}: {exc}") from exc


def load_config(
    path: str | Path | None = None,
    *,
    profile: str | None = None,
    settings: AssistSettings | None = None,
) -> AssistConfig:
    """The config for ``profile`` (default: ``settings.profile``) from ``path`` (default:
    ``settings.config_path``). A missing file falls back to the built-in profiles.
    ``ASSIST_FREE_SQL`` (``settings.free_sql``), when set, decides ``sql.enabled``."""
    s = settings or AssistSettings.from_env()
    chosen = profile or s.profile
    if chosen not in PROFILES:
        raise ConfigError(f"profile must be one of {', '.join(PROFILES)}: {chosen!r}")
    file = Path(path) if path is not None else s.config_path
    if file.is_file():
        with file.open(encoding="utf-8") as fh:
            data = yaml.safe_load(fh) or {}
        if not isinstance(data, dict):
            raise ConfigError(f"{file}: expected a mapping")
    else:
        data = {"base": {}, "profiles": _default_profiles()}
    cfg = config_from_mapping(data, chosen)
    if s.free_sql is not None and s.free_sql != cfg.sql.enabled:  # ASSIST_FREE_SQL wins
        cfg = cfg.model_copy(update={"sql": cfg.sql.model_copy(update={"enabled": s.free_sql})})
    return cfg
