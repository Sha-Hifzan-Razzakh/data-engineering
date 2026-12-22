"""ASSIST-02: indexing and retrieval end to end, Qdrant local mode + hash embeddings."""

from __future__ import annotations

import hashlib
from pathlib import Path

import pytest
from qdrant_client import QdrantClient

from de_assist.config import AssistConfig, QdrantConfig, RerankerConfig, load_config
from de_assist.ingestion.reader import SEP
from de_assist.retrieval.search import DocIndex, build_doc_index
from de_assist.settings import AssistSettings
from de_assist.store.qdrant import DocStore, EmbeddingSpaceMismatch

REPO = Path(__file__).resolve().parents[3]

GUIDE = """# Demo guide

## Install

Install the package with pip and start the zanzibar service. The service listens on a local
port, writes its log to the console and stops when you press control and C in the terminal.

## Operate

Run the engine every morning; check the quokka dashboard for failures. A red tile means a run
failed and its step log names the step; a grey tile means the run has not started yet today.
"""
RUNBOOK = """# Runbook: replay

Use this when the e1_demo_daily DAG fails. Clear the task and rerun the interval.
"""
DAG = """# Demo DAG: replays one day.
dag_id: e1_demo_daily
schedule: "0 1 * * *"
tasks:
  - task_id: replay
    callable: e1.demo.replay
"""


def _settings() -> AssistSettings:
    return AssistSettings.from_env(
        {"ASSIST_PROFILE": "offline", "ASSIST_CONFIG": str(REPO / "configs/assist.yaml")}
    )


def _write(root: Path, rel: str, text: str) -> Path:
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    _write(tmp_path, "docs/guide/demo.md", GUIDE)
    _write(tmp_path, "docs/e1/runbooks/replay.md", RUNBOOK)
    _write(tmp_path, "airflow/config/dags/e1_demo_daily.yaml", DAG)
    _write(tmp_path, "docs/guide/images/skip.md", "# Not indexed\n\nzanzibar\n")
    return tmp_path


def _index(root: Path, config: AssistConfig | None = None) -> DocIndex:
    cfg = config or load_config(settings=_settings())
    return build_doc_index(
        cfg, _settings(), qdrant_client=QdrantClient(location=":memory:"), repo_root=root
    )


async def test_incremental_index_skips_unchanged_files(repo: Path) -> None:
    idx = _index(repo)
    first = await idx.index()
    assert (first.files_seen, first.files_indexed, first.files_failed) == (3, 3, 0)
    assert first.chunks > 0 and first.commit_sha is None  # not a git checkout
    second = await idx.index()
    assert (second.files_indexed, second.files_unchanged, second.chunks) == (0, 3, 0)
    stats = await idx.stats()
    assert stats["documents"] == 3 and stats["chunks"] == first.chunks
    assert second.as_dict()["files_unchanged"] == 3


async def test_changed_file_switches_versions(repo: Path) -> None:
    idx = _index(repo)
    await idx.index()
    old = hashlib.sha256((repo / "docs/guide/demo.md").read_bytes()).hexdigest()
    hits = await idx.search("zanzibar service")
    assert hits and hits[0].doc_key == "docs/guide/demo.md" and hits[0].doc_version == old

    _write(repo, "docs/guide/demo.md", GUIDE.replace("zanzibar", "wombat"))
    report = await idx.index()
    assert (report.files_indexed, report.files_unchanged) == (1, 2)
    new = hashlib.sha256((repo / "docs/guide/demo.md").read_bytes()).hexdigest()
    assert all("zanzibar" not in h.text for h in await idx.search("zanzibar"))
    hits = await idx.search("wombat service")
    assert hits[0].doc_key == "docs/guide/demo.md" and hits[0].doc_version == new
    # the old version is kept, inactive, so a stored analysis can still be traced to it
    store = idx.store
    assert await store.count(doc_key="docs/guide/demo.md", version=old, active=False) > 0
    assert await store.count(doc_key="docs/guide/demo.md", version=old, active=True) == 0
    assert await store.active_version("docs/guide/demo.md") == new


async def test_removed_file_is_deactivated_on_a_full_run(repo: Path) -> None:
    idx = _index(repo)
    await idx.index()
    (repo / "docs/e1/runbooks/replay.md").unlink()
    report = await idx.index()
    assert report.files_removed == 1
    assert all(h.doc_key != "docs/e1/runbooks/replay.md" for h in await idx.search("clear task"))


async def test_explicit_paths_and_missing_ones(repo: Path) -> None:
    idx = _index(repo)
    report = await idx.index(["docs/guide/demo.md", "docs/guide/nope.md"])
    assert (report.files_indexed, report.files_failed) == (1, 1)
    assert report.files_removed == 0  # explicit paths never prune


async def test_rebuild_fills_a_new_collection_then_switches(repo: Path) -> None:
    idx = _index(repo)
    await idx.index()
    before = (await idx.stats())["physical"]
    report = await idx.index(rebuild=True)
    assert report.rebuilt and report.files_indexed == 3
    after = await idx.stats()
    assert after["physical"] != before and after["documents"] == 3
    assert not await idx.store.client.collection_exists(before)
    assert (await idx.search("zanzibar"))[0].doc_key == "docs/guide/demo.md"


async def test_failed_file_keeps_the_previous_version(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    idx = _index(repo)
    await idx.index()
    _write(repo, "docs/guide/demo.md", GUIDE + "\nNew paragraph.\n")

    class Down:
        async def aget_text_embedding_batch(self, texts: list[str]) -> list[list[float]]:
            raise RuntimeError("embedding service down")

    monkeypatch.setattr(idx.indexer, "embedding", Down())
    report = await idx.index()
    failed = [f for f in report.files if f.outcome == "failed"]
    assert [f.doc_key for f in failed] == ["docs/guide/demo.md"]
    assert "embedding service down" in (failed[0].error or "")
    assert (await idx.search("zanzibar"))[0].doc_key == "docs/guide/demo.md"


async def test_another_embedding_space_is_refused() -> None:
    client = QdrantClient(location=":memory:")
    base = AssistConfig(qdrant=QdrantConfig(location="memory", collection="shared"))
    await DocStore(client, base).ensure()
    other = base.model_copy(
        update={"embedding": base.embedding.model_copy(update={"model": "other-model"})}
    )
    with pytest.raises(EmbeddingSpaceMismatch, match="embed_model"):
        await DocStore(client, other).ensure()


async def test_hybrid_search_keeps_every_stage_and_filters_kinds(repo: Path) -> None:
    idx = _index(repo)
    await idx.index()
    hits = await idx.search("how do I check the quokka dashboard", top_k=2)
    trace = idx.last_search_trace()
    assert trace is not None and trace["strategy"] == "hybrid"
    assert set(trace["stages"]) == {"dense", "sparse", "fused"}
    assert trace["selected"] == [h.chunk_id for h in hits]
    assert hits[0].doc_key == "docs/guide/demo.md" and hits[0].section == f"Demo guide{SEP}Operate"
    assert hits[0].indexed_at.tzinfo is not None
    only_dags = await idx.search("replay the interval", source_kinds=["dag"])
    assert only_dags and {h.source_kind for h in only_dags} == {"dag"}
    assert await idx.search("quokka", source_kinds=["contract"]) == []


async def test_reranker_stage_when_enabled(repo: Path) -> None:
    cfg = load_config(settings=_settings())
    cfg = cfg.model_copy(update={"reranker": RerankerConfig(enabled=True, provider="fake")})
    idx = _index(repo, cfg)
    await idx.index()
    hits, trace = await idx.search_with_trace("zanzibar service install")
    assert trace["rerank"]["applied"] is True and "reranked" in trace["stages"]
    assert hits[0].doc_key == "docs/guide/demo.md"


REAL = [
    "airflow/config/dags/e1_berka_daily.yaml",
    "airflow/config/dags/e1_cfpb_daily.yaml",
    "docs/e1/runbooks/backfill.md",
    "docs/guide/getting-started.md",
    "specs/E1-uae-bank/P1-core-banking-batch/pipeline.yaml",
]


async def test_real_docs_identifier_question_routes_to_sparse() -> None:
    idx = _index(REPO)
    report = await idx.index(REAL)
    assert report.files_indexed == len(REAL) and report.files_failed == 0
    assert report.commit_sha is None or len(report.commit_sha) == 40

    hits = await idx.search("What does e1_berka_daily do?", top_k=4)
    trace = idx.last_search_trace()
    assert trace is not None
    assert trace["strategy"] == "sparse" and trace["identifiers"] == {"dag": ["e1_berka_daily"]}
    assert set(trace["stages"]) == {"sparse"}
    assert hits[0].doc_key in {
        "airflow/config/dags/e1_berka_daily.yaml",
        "docs/e1/runbooks/backfill.md",
    }
    assert "e1_berka_daily" in hits[0].text
    dag = next(h for h in hits if h.doc_key.endswith("e1_berka_daily.yaml"))
    assert dag.source_kind == "dag"
    assert dag.doc_version == hashlib.sha256((REPO / REAL[0]).read_bytes()).hexdigest()
    assert dag.commit_sha == report.commit_sha

    table = await idx.search("which columns does silver.transaction have", top_k=3)
    assert any(h.doc_key.endswith("P1-core-banking-batch/pipeline.yaml") for h in table)

    start = await idx.search("how do I start Postgres", top_k=3, source_kinds=["guide"])
    assert start[0].doc_key == "docs/guide/getting-started.md"
    assert "Start Postgres" in (start[0].section or "")
