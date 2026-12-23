"""Shared fixtures of the workflow and API tests (imported by both conftests).

One Inspector demo database per session (real engine runs, migrated to head, so the ``assist``
and ``analytics`` schemas exist), shared by ``tests/assist/graph`` and ``tests/assist/api``:
building it runs the engine and takes ~30 s. Tests write analyses and recipe runs into it, so
they assert on what they created (their own ids, unique params), never on table totals.

The document index holds a few real docs of the repo, indexed once per module with the offline
hash embeddings in Qdrant local mode.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Iterator, Sequence
from pathlib import Path
from typing import Any

import psycopg
import pytest
from psycopg import sql
from qdrant_client import QdrantClient

from de_assist.answer import usage
from de_assist.config import AssistConfig, load_config
from de_assist.data.executor import CatalogQueryRunner
from de_assist.graph.workflow import Assistant, build_assistant
from de_assist.providers.llms import EvidenceEchoLLM
from de_assist.retrieval.search import DocIndex, build_doc_index
from de_assist.settings import AssistSettings
from de_assist.types import DocChunk, SourceKind
from de_core.inspect.demo import DemoSummary, build_demo
from de_core.inspect.settings import default_repo_root

REPO = Path(__file__).resolve().parents[3]
DOCS = ("docs/e1/runbooks/backfill.md", "docs/guide/troubleshooting.md")
P1 = "e1_p1_core_banking"

_DEMO: dict[str, DemoSummary] = {}


def settings_for(dsn: str | None) -> AssistSettings:
    env = {"ASSIST_PROFILE": "offline", "ASSIST_CONFIG": str(REPO / "configs" / "assist.yaml")}
    if dsn:
        env["ASSIST_DSN"] = dsn
    return AssistSettings.from_env(env)


def config() -> AssistConfig:
    return load_config(settings=settings_for(None))


class EmptyDocs:
    """A ``DocSearch`` that finds nothing (the no-evidence path)."""

    async def search(
        self, text: str, *, top_k: int = 8, source_kinds: Sequence[SourceKind] | None = None
    ) -> list[DocChunk]:
        return []


def make_assistant(dsn: str, doc_index: Any, **kw: Any) -> tuple[Assistant, EvidenceEchoLLM]:
    """The offline assistant over the demo database; returns the echo LLM to count calls."""
    llm = kw.pop("llm", None) or EvidenceEchoLLM()
    a = build_assistant(
        kw.pop("config", None) or config(),
        settings_for(dsn),
        query_runner=kw.pop("query_runner", None) or CatalogQueryRunner(dsn),
        doc_index=doc_index,
        llm=llm,
        **kw,
    )
    return a, llm


@pytest.fixture(scope="session")
def demo_db(pg_server_dsn: str) -> Iterator[DemoSummary]:
    """The demo database, built once for the graph and the API tests."""
    if pg_server_dsn in _DEMO:
        yield _DEMO[pg_server_dsn]
        return
    name = f"t_assist06_{uuid.uuid4().hex[:8]}"
    with psycopg.connect(pg_server_dsn, autocommit=True) as conn:
        conn.execute(
            sql.SQL("CREATE DATABASE {} ENCODING 'UTF8' TEMPLATE template0").format(
                sql.Identifier(name)
            )
        )
    base, _, _ = pg_server_dsn.rpartition("/")
    _DEMO[pg_server_dsn] = build_demo(f"{base}/{name}", repo_root=default_repo_root())
    try:
        yield _DEMO[pg_server_dsn]
    finally:
        _DEMO.pop(pg_server_dsn, None)
        with psycopg.connect(pg_server_dsn, autocommit=True) as conn:
            conn.execute(
                sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name))
            )


@pytest.fixture(scope="module")
def doc_index() -> DocIndex:
    """A few real docs of the repo in an in-memory Qdrant collection."""
    s = settings_for(None)
    idx = build_doc_index(
        load_config(settings=s), s, qdrant_client=QdrantClient(location=":memory:"), repo_root=REPO
    )
    report = asyncio.run(idx.index(paths=list(DOCS)))
    assert report.files_indexed == len(DOCS) and report.chunks > 0
    return idx


@pytest.fixture(scope="session", autouse=True)
def _no_tiktoken() -> Iterator[None]:
    """Token counts are word estimates: tiktoken would try to download its encoding. Session
    scope, so the module-scoped API fixtures that ask questions are covered too."""
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(usage, "_encoding", lambda: None)
        yield
