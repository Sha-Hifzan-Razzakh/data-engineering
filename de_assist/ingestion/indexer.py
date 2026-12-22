"""Indexer: file -> blocks -> chunks -> dense + BM25 vectors -> Qdrant, with safe version switching.

Per file (policy-intel ``rag_core.ingestion.indexer``, adapted):

1. ``doc_key`` = repo-relative path, ``doc_version`` = sha256 of the file's bytes. When that
   version is already the active one, the file is ``unchanged`` and nothing is embedded.
2. Reader -> blocks -> ``SectionAwareNodeParser`` -> chunks.
3. Every chunk is embedded (dense) and BM25-encoded (sparse) from the same text: its
   ``embed_metadata_keys`` lines (path, section) above the chunk text.
4. Chunks are written with ``is_active=false``, counted, then the version is activated and the
   file's other versions are deactivated in one request. On any failure the new version is
   deleted and the previous one keeps serving.

Every chunk carries ``commit_sha`` (``git rev-parse HEAD`` at index time, when git is there) and
``indexed_at`` (UTC), so an answer can say which state of the docs it read.

``rebuild`` writes every file into a new collection and switches the alias only when all of them
succeeded; a failure leaves the old collection serving. A full run (no explicit paths) also
deactivates documents whose file left the corpus.
"""

from __future__ import annotations

import hashlib
import logging
import subprocess
import time
from collections.abc import Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

from llama_index.core.base.embeddings.base import BaseEmbedding

from de_assist.config import AssistConfig
from de_assist.ingestion.corpus import CorpusFile
from de_assist.ingestion.reader import read_text, title_of
from de_assist.ingestion.section_parser import Chunk, SectionAwareNodeParser
from de_assist.store import qdrant as Q
from de_assist.store.qdrant import ChunkRecord, DocStore

log = logging.getLogger(__name__)

Outcome = Literal["indexed", "unchanged", "failed", "removed"]


class IndexingError(RuntimeError):
    pass


@dataclass
class FileResult:
    doc_key: str
    source_kind: str
    outcome: Outcome
    version: str | None = None
    chunks: int = 0
    ms: float = 0.0
    error: str | None = None


@dataclass
class IndexReport:
    """What one ``index`` call did, file by file."""

    collection: str
    started_at: datetime
    ended_at: datetime | None = None
    commit_sha: str | None = None
    rebuilt: bool = False
    files: list[FileResult] = field(default_factory=list)

    def _n(self, outcome: Outcome) -> int:
        return sum(1 for f in self.files if f.outcome == outcome)

    @property
    def files_seen(self) -> int:
        return sum(1 for f in self.files if f.outcome != "removed")

    @property
    def files_indexed(self) -> int:
        return self._n("indexed")

    @property
    def files_unchanged(self) -> int:
        return self._n("unchanged")

    @property
    def files_failed(self) -> int:
        return self._n("failed")

    @property
    def files_removed(self) -> int:
        return self._n("removed")

    @property
    def chunks(self) -> int:
        """Chunks written by this call."""
        return sum(f.chunks for f in self.files if f.outcome == "indexed")

    def as_dict(self) -> dict[str, Any]:
        """JSON-safe summary (CLI ``--json``, API)."""
        return {
            "collection": self.collection,
            "started_at": self.started_at.isoformat(),
            "ended_at": self.ended_at.isoformat() if self.ended_at else None,
            "commit_sha": self.commit_sha,
            "rebuilt": self.rebuilt,
            "files_seen": self.files_seen,
            "files_indexed": self.files_indexed,
            "files_unchanged": self.files_unchanged,
            "files_failed": self.files_failed,
            "files_removed": self.files_removed,
            "chunks": self.chunks,
            "files": [asdict(f) for f in self.files],
        }


def git_head(root: Path) -> str | None:
    """``git rev-parse HEAD`` in ``root``; None outside a git checkout or without git."""
    try:
        out = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            cwd=root,
            capture_output=True,
            text=True,
            timeout=5,
            check=True,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    return out.stdout.strip() or None


def embed_text(chunk_text: str, meta: dict[str, Any], keys: Sequence[str]) -> str:
    """What is embedded and BM25-encoded: ``key: value`` lines, a blank line, the chunk."""
    lines = [f"{k}: {meta[k]}" for k in keys if meta.get(k) not in (None, "")]
    return "\n".join(lines) + "\n\n" + chunk_text if lines else chunk_text


class Indexer:
    def __init__(self, config: AssistConfig, store: DocStore, embedding: BaseEmbedding) -> None:
        self.config, self.store, self.embedding = config, store, embedding
        c = config.chunking
        self.parser = SectionAwareNodeParser(
            chunk_size=c.chunk_size,
            chunk_overlap=c.overlap,
            min_tokens=c.min_tokens,
            tokenizer=c.tokenizer,
        )

    def chunk(self, text: str, path: Path) -> tuple[list[Chunk], str]:
        """Chunks of one file's text and its title (Markdown: first heading, else file name)."""
        blocks = read_text(text, path.suffix)
        return self.parser.chunk_blocks(blocks), title_of(path, blocks)

    async def index_file(
        self,
        file: CorpusFile,
        *,
        store: DocStore | None = None,
        commit_sha: str | None = None,
        indexed_at: datetime | None = None,
    ) -> FileResult:
        target = store or self.store
        started = time.perf_counter()

        def done(outcome: Outcome, **kw: Any) -> FileResult:
            ms = round((time.perf_counter() - started) * 1000, 1)
            return FileResult(file.doc_key, file.source_kind, outcome, ms=ms, **kw)

        try:
            raw = file.path.read_bytes()
        except OSError as exc:
            return done("failed", error=f"{type(exc).__name__}: {exc}")
        version = hashlib.sha256(raw).hexdigest()
        active = await target.active_version(file.doc_key)
        if active == version:
            stored = await target.count(doc_key=file.doc_key, version=version)
            return done("unchanged", version=version, chunks=stored)
        try:
            chunks, title = self.chunk(raw.decode("utf-8"), file.path)
            if not chunks:
                await target.deactivate_document(file.doc_key)
                return done("indexed", version=version, chunks=0)
            records = await self._records(file, version, chunks, title, commit_sha, indexed_at)
            # leftovers of an earlier failed run, or an old copy of the same content: rewrite them
            if await target.count(doc_key=file.doc_key, version=version):
                await target.delete_version(file.doc_key, version)
            await target.upsert(records)
            written = await target.count(doc_key=file.doc_key, version=version)
            if written != len(records):
                raise IndexingError(f"wrote {written} chunks, expected {len(records)}")
            await target.activate_version(file.doc_key, version)
        except Exception as exc:
            log.exception("indexing %s failed", file.doc_key)
            try:
                await target.delete_version(file.doc_key, version)
            except Exception:  # the store itself is down: nothing more to clean
                log.warning("could not delete the partial version of %s", file.doc_key)
            return done("failed", version=version, error=f"{type(exc).__name__}: {exc}")
        return done("indexed", version=version, chunks=len(records))

    async def _records(
        self,
        file: CorpusFile,
        version: str,
        chunks: list[Chunk],
        title: str,
        commit_sha: str | None,
        indexed_at: datetime | None,
    ) -> list[ChunkRecord]:
        when = (indexed_at or datetime.now(UTC)).isoformat(timespec="seconds")
        manifest = self.config.embedding_manifest()
        tok = self.parser.token_counter
        payloads: list[dict[str, Any]] = [
            {
                Q.TEXT: c.text,
                Q.DOC_KEY: file.doc_key,
                Q.DOC_VERSION: version,
                Q.SOURCE_KIND: file.source_kind,
                Q.SECTION: c.section,
                Q.TITLE: title,
                Q.COMMIT_SHA: commit_sha,
                Q.INDEXED_AT: when,
                Q.IS_ACTIVE: False,
                Q.CHUNK_INDEX: i,
                Q.TOKEN_COUNT: tok.count(c.text),
                **{k: manifest[k] for k in Q.PROVENANCE_KEYS},
            }
            for i, c in enumerate(chunks)
        ]
        keys = self.config.chunking.embed_metadata_keys
        texts = [embed_text(p[Q.TEXT], p, keys) for p in payloads]
        dense = await self.embedding.aget_text_embedding_batch(texts)
        bm25 = self.store.bm25
        return [
            ChunkRecord(
                id=Q.chunk_id(file.doc_key, version, i),
                dense=list(vec),
                sparse=bm25.encode_document(t),
                payload=p,
            )
            for i, (p, t, vec) in enumerate(zip(payloads, texts, dense, strict=True))
        ]

    async def index_files(
        self,
        files: Sequence[CorpusFile],
        *,
        rebuild: bool = False,
        prune: bool = False,
        missing: Sequence[str] = (),
        root: Path | None = None,
    ) -> IndexReport:
        """Index ``files``. ``prune``: deactivate stored documents not among them (a full run).
        ``missing``: explicit paths that do not exist or cannot be read, reported as failed."""
        await self.store.ensure()
        report = IndexReport(
            collection=self.store.collection,
            started_at=datetime.now(UTC),
            commit_sha=git_head(root) if root is not None else None,
            rebuilt=rebuild,
        )
        report.files += [
            FileResult(m, "other", "failed", error="no such file or unsupported type")
            for m in missing
        ]
        target = await self.store.start_rebuild() if rebuild else self.store
        for f in files:
            result = await self.index_file(
                f, store=target, commit_sha=report.commit_sha, indexed_at=report.started_at
            )
            report.files.append(result)
        if rebuild:
            if report.files_failed:
                log.warning("rebuild aborted: %d files failed", report.files_failed)
                await self.store.abort_rebuild(target)
                report.rebuilt = False
            else:
                await self.store.finish_rebuild(target)
        if prune and (report.rebuilt or not rebuild):
            keep = {f.doc_key for f in files}
            for doc_key, info in (await self.store.documents()).items():
                if doc_key not in keep and info["active_version"]:
                    await self.store.deactivate_document(doc_key)
                    kind = str(info.get("source_kind") or "other")
                    report.files.append(FileResult(doc_key, kind, "removed"))
        report.ended_at = datetime.now(UTC)
        return report
