"""The corpus: ``corpus.include`` / ``exclude`` globs (repo-relative) -> files with a source kind.

The first include group whose glob matches a file decides its ``source_kind``, so the narrow
globs (runbooks) come before the broad ones (``docs/e1/**``). ``**`` matches any number of
folders, ``*`` and ``?`` stay inside one; matching is on POSIX paths, so it is the same on every
OS. Only files a reader supports and no bigger than ``max_file_bytes`` are kept.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

from de_assist.config import CorpusConfig
from de_assist.ingestion.reader import SUFFIXES
from de_assist.types import SourceKind


@dataclass(frozen=True)
class CorpusFile:
    path: Path
    """Absolute path."""
    doc_key: str
    """Repo-relative POSIX path: the document's stable id."""
    source_kind: SourceKind


@lru_cache(maxsize=256)
def glob_regex(pattern: str) -> re.Pattern[str]:
    """``docs/**/*.md`` -> a regex over a whole repo-relative POSIX path."""
    out: list[str] = []
    i = 0
    while i < len(pattern):
        if pattern.startswith("**/", i):
            out.append("(?:.*/)?")
            i += 3
        elif pattern.startswith("**", i):
            out.append(".*")
            i += 2
        elif pattern[i] == "*":
            out.append("[^/]*")
            i += 1
        elif pattern[i] == "?":
            out.append("[^/]")
            i += 1
        else:
            out.append(re.escape(pattern[i]))
            i += 1
    return re.compile("".join(out) + r"\Z")


def matches(rel: str, patterns: Iterable[str]) -> bool:
    return any(glob_regex(p).match(rel) for p in patterns)


def classify(rel: str, cfg: CorpusConfig) -> SourceKind | None:
    """The source kind of a repo-relative path, or None when no include glob takes it."""
    if matches(rel, cfg.exclude):
        return None
    for group in cfg.include:
        if matches(rel, group.globs):
            return group.source_kind
    return None


def relative_key(path: Path, root: Path) -> str:
    return path.resolve().relative_to(root.resolve()).as_posix()


def _eligible(path: Path, cfg: CorpusConfig) -> bool:
    return (
        path.is_file()
        and path.suffix.lower() in SUFFIXES
        and path.stat().st_size <= cfg.max_file_bytes
    )


def discover(root: Path, cfg: CorpusConfig) -> list[CorpusFile]:
    """Every corpus file under ``root``, sorted by doc_key."""
    found: dict[str, CorpusFile] = {}
    for group in cfg.include:
        for pattern in group.globs:
            for path in root.glob(pattern):
                if not _eligible(path, cfg):
                    continue
                rel = relative_key(path, root)
                kind = classify(rel, cfg)
                if kind is not None and rel not in found:
                    found[rel] = CorpusFile(path.resolve(), rel, kind)
    return [found[k] for k in sorted(found)]


def resolve_paths(root: Path, paths: Sequence[str | Path], cfg: CorpusConfig) -> list[CorpusFile]:
    """Explicit files or folders (absolute or repo-relative). A file no include glob takes is
    still indexed, as ``other``; excluded and unsupported files are skipped."""
    out: dict[str, CorpusFile] = {}
    for raw in paths:
        p = Path(raw)
        p = p if p.is_absolute() else root / p
        files = sorted(f for f in p.rglob("*") if f.is_file()) if p.is_dir() else [p]
        for f in files:
            if not _eligible(f, cfg):
                continue
            rel = relative_key(f, root)
            if matches(rel, cfg.exclude):
                continue
            out[rel] = CorpusFile(f.resolve(), rel, classify(rel, cfg) or "other")
    return [out[k] for k in sorted(out)]
