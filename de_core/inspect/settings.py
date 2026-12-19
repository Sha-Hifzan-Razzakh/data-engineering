"""Inspector settings from the environment.

``INSPECT_DSN`` (falls back to ``E1BANK_DSN``, the DSN every other tool reads; the old
``E1_DSN`` is still honoured as a deprecated last fallback), ``INSPECT_SHOW_PII`` (default false),
``INSPECT_API_KEY`` (optional; when set every ``/api`` call needs ``X-API-Key``),
``INSPECT_REPO_ROOT`` (where ``specs/`` and ``airflow/config/dags/`` live; default: the repo
this package is installed from) and ``INSPECT_CORS_ORIGINS`` (comma-separated, for local
frontend development; empty means CORS off).
"""

from __future__ import annotations

import os
import warnings
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path

from de_core.pipeline.sqlfiles import find_repo_root

_TRUE = {"1", "true", "yes", "on"}
#: Where the database to inspect comes from, first match wins. ``E1_DSN`` is deprecated.
DSN_VARS = ("INSPECT_DSN", "E1BANK_DSN", "E1_DSN")


def dsn_from_env(env: Mapping[str, str]) -> str | None:
    """``INSPECT_DSN``, else ``E1BANK_DSN``, else the deprecated ``E1_DSN`` (with a warning)."""
    for name in DSN_VARS:
        value = env.get(name)
        if value:
            if name == "E1_DSN":
                warnings.warn(
                    "E1_DSN is deprecated: set INSPECT_DSN or E1BANK_DSN instead",
                    DeprecationWarning,
                    stacklevel=3,
                )
            return value
    return None


def default_repo_root() -> Path:
    """The repository this package lives in (editable install), else the nearest one."""
    here = Path(__file__).resolve().parents[2]
    if (here / "pyproject.toml").exists():
        return here
    return find_repo_root()


@dataclass(frozen=True)
class Settings:
    dsn: str | None = None
    show_pii: bool = False
    api_key: str | None = None
    repo_root: Path = field(default_factory=default_repo_root)
    cors_origins: tuple[str, ...] = ()

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Settings:
        e = os.environ if env is None else env
        root = e.get("INSPECT_REPO_ROOT")
        origins = tuple(
            o.strip() for o in e.get("INSPECT_CORS_ORIGINS", "").split(",") if o.strip()
        )
        return cls(
            dsn=dsn_from_env(e),
            show_pii=e.get("INSPECT_SHOW_PII", "").strip().lower() in _TRUE,
            api_key=e.get("INSPECT_API_KEY") or None,
            repo_root=Path(root).resolve() if root else default_repo_root(),
            cors_origins=origins,
        )
