"""Assist settings from the environment (docs/assist/SPEC.md section 12).

``ASSIST_ENABLED`` (default false: the Inspector mounts ``/api/v1/assist`` only when true),
``ASSIST_DSN`` (the role that may write ``assist.*`` and ``analytics.*``; default
``E1BANK_DSN``), ``ASSIST_CONFIG`` (default ``configs/assist.yaml`` in the repo),
``ASSIST_PROFILE`` (``default`` or ``offline``), ``QDRANT_URL`` and ``QDRANT_API_KEY``.
``OPENROUTER_API_KEY`` (the LLM) and ``OPENAI_API_KEY`` (embeddings) are needed only by the
``default`` profile. ``ASSIST_FREE_SQL`` (true/false; unset: ``sql.enabled`` of the config)
turns model-written SQL on or off. Reads go through the Inspector's read-only DSN
(``de_core.inspect.settings``).
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

from de_core.pipeline.sqlfiles import find_repo_root

_TRUE = {"1", "true", "yes", "on"}
PROFILES = ("default", "offline")


@dataclass(frozen=True)
class AssistSettings:
    enabled: bool
    write_dsn: str | None
    config_path: Path
    profile: str
    qdrant_url: str | None
    qdrant_api_key: str | None
    openrouter_api_key: str | None = None
    openai_api_key: str | None = None
    free_sql: bool | None = None
    """``ASSIST_FREE_SQL``: None when unset, so the config decides."""

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> AssistSettings:
        e = os.environ if env is None else env
        profile = e.get("ASSIST_PROFILE", "default") or "default"
        if profile not in PROFILES:
            raise ValueError(f"ASSIST_PROFILE must be one of {', '.join(PROFILES)}: {profile!r}")
        config = e.get("ASSIST_CONFIG") or str(find_repo_root() / "configs" / "assist.yaml")
        return cls(
            enabled=e.get("ASSIST_ENABLED", "").strip().lower() in _TRUE,
            write_dsn=e.get("ASSIST_DSN") or e.get("E1BANK_DSN") or None,
            config_path=Path(config),
            profile=profile,
            qdrant_url=e.get("QDRANT_URL") or None,
            qdrant_api_key=e.get("QDRANT_API_KEY") or None,
            openrouter_api_key=e.get("OPENROUTER_API_KEY") or None,
            openai_api_key=e.get("OPENAI_API_KEY") or None,
            free_sql=_flag(e.get("ASSIST_FREE_SQL")),
        )


def _flag(value: str | None) -> bool | None:
    """A true/false variable; None when unset or empty."""
    if value is None or not value.strip():
        return None
    return value.strip().lower() in _TRUE
