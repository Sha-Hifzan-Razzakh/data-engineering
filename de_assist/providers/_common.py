"""Helpers shared by the provider factories (policy-intel ``rag_core.providers._common``)."""

from __future__ import annotations

import importlib
import os
import re
from collections.abc import Mapping
from types import ModuleType


class ProviderNotInstalled(ImportError):
    """A provider integration is not installed; the message names the extra to install."""


class ProviderConfigError(ValueError):
    """A provider is missing something it needs (usually its API key)."""


def require(module: str, extra: str = "assist", *, package: str | None = None) -> ModuleType:
    """Import an optional LlamaIndex integration, or explain how to install it: the extra that
    brings it, or ``package`` when no extra of this repo does."""
    try:
        return importlib.import_module(module)
    except ImportError as exc:
        how = f"pip install {package}" if package else f"pip install -e '.[{extra}]'"
        raise ProviderNotInstalled(f"'{module}' is not installed. Install it with:  {how}") from exc


def api_key(
    env_name: str | None,
    *,
    provider: str,
    required: bool = True,
    env: Mapping[str, str] | None = None,
) -> str | None:
    """The key held by ``env_name``; a clear error naming the variable when it is required."""
    source = os.environ if env is None else env
    value = source.get(env_name) if env_name else None
    if required and env_name and not value:
        raise ProviderConfigError(
            f"provider '{provider}' needs the environment variable {env_name}"
        )
    return value or None


_STOP = frozenset(
    [
        "the",
        "a",
        "an",
        "is",
        "are",
        "was",
        "were",
        "of",
        "to",
        "and",
        "or",
        "in",
        "on",
        "for",
        "what",
        "how",
        "be",
        "shall",
        "will",
        "does",
        "do",
        "did",
        "with",
        "by",
        "this",
        "that",
        "it",
        "as",
        "at",
        "any",
        "all",
        "our",
        "which",
        "who",
        "when",
        "why",
        "from",
    ]
)
_WORD = re.compile(r"[a-z0-9]+")


def words(text: str) -> list[str]:
    """Lower-cased content words: what the offline fakes compare (hash embedding, echo LLM)."""
    return [w for w in _WORD.findall(text.lower()) if w not in _STOP and len(w) > 1]
