"""Pipeline config files: the ``pipeline.yaml`` under ``specs/`` whose ``pipeline.id`` matches.

Gives the raw YAML text, its repo-relative path, the tags and the observability settings
(``freshness_max`` and friends, pipeline defaults and per entity). Files are parsed once per
modification time. ``${ENV}`` references are left unresolved (``require_env=False``).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import timedelta
from pathlib import Path
from typing import Any

import yaml

from de_core.config.loader import config_hash, parse_config
from de_core.config.models import Observability
from de_core.errors import ConfigError

SPECS_GLOB = "specs/**/pipeline.yaml"


@dataclass(frozen=True)
class PipelineFile:
    pipeline_id: str
    path: str  # relative to the repo root, POSIX separators
    text: str
    file_hash: str  # config hash of the file as it is on disk
    tags: list[str] = field(default_factory=list)
    observability: dict[str, Any] | None = None
    entity_freshness_minutes: dict[str, float | None] = field(default_factory=dict)


_CACHE: dict[tuple[Path, int], PipelineFile | None] = {}


def minutes(value: timedelta | None) -> int | float | None:
    """A duration in minutes; whole minutes as an int."""
    if value is None:
        return None
    m = value.total_seconds() / 60
    return int(m) if m == int(m) else round(m, 3)


def observability_dict(obs: Observability) -> dict[str, Any]:
    return {
        "freshness_max_minutes": minutes(obs.freshness_max),
        "volume_band": obs.volume_band,
        "null_rate": obs.null_rate,
        "distribution": list(obs.distribution),
    }


def _parse(path: Path, root: Path) -> PipelineFile | None:
    try:
        text = path.read_text(encoding="utf-8")
        raw = yaml.safe_load(text)
    except (OSError, yaml.YAMLError):
        return None
    if not isinstance(raw, dict) or not isinstance(raw.get("pipeline"), dict):
        return None
    pid = raw["pipeline"].get("id")
    if not pid:
        return None
    rel = path.relative_to(root).as_posix() if path.is_relative_to(root) else str(path)
    tags = [str(t) for t in raw["pipeline"].get("tags") or []]
    digest = config_hash(raw)
    try:
        loaded = parse_config(text, require_env=False, path=path)
    except ConfigError:
        return PipelineFile(str(pid), rel, text, digest, tags)
    cfg = loaded.config
    return PipelineFile(
        str(pid),
        rel,
        text,
        digest,
        tags,
        observability_dict(cfg.defaults.observability),
        {e.name: minutes(e.observability.freshness_max) for e in cfg.resolved_entities()},
    )


def _load(path: Path, root: Path) -> PipelineFile | None:
    try:
        key = (path, path.stat().st_mtime_ns)
    except OSError:
        return None
    if key not in _CACHE:
        _CACHE[key] = _parse(path, root)
    return _CACHE[key]


def pipeline_files(repo_root: Path) -> dict[str, PipelineFile]:
    """Every parsable pipeline file under ``specs/``, by pipeline id (first path wins)."""
    out: dict[str, PipelineFile] = {}
    for path in sorted(repo_root.glob(SPECS_GLOB)):
        pf = _load(path, repo_root)
        if pf is not None and pf.pipeline_id not in out:
            out[pf.pipeline_id] = pf
    return out


def pipeline_file(repo_root: Path, pipeline_id: str) -> PipelineFile | None:
    return pipeline_files(repo_root).get(pipeline_id)


def freshness_minutes(pf: PipelineFile | None, entity: str) -> int | float | None:
    """The entity's ``freshness_max`` (its own, else the pipeline default) in minutes."""
    if pf is None:
        return None
    if entity in pf.entity_freshness_minutes:
        return pf.entity_freshness_minutes[entity]
    return (pf.observability or {}).get("freshness_max_minutes")
