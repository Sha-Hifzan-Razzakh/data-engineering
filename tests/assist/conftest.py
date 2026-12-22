"""Assist tests run offline: fake providers, Qdrant local mode, the temporary Postgres.

Skipped as a whole when the ``assist`` extra is not installed.
"""

from __future__ import annotations

import pytest

pytest.importorskip("llama_index.core", reason="needs the assist extra: pip install -e '.[assist]'")
pytest.importorskip("langgraph", reason="needs the assist extra: pip install -e '.[assist]'")


@pytest.fixture(autouse=True)
def _offline_profile(monkeypatch: pytest.MonkeyPatch) -> None:
    """Every assist test uses the offline profile unless it sets another one itself."""
    monkeypatch.setenv("ASSIST_PROFILE", "offline")
