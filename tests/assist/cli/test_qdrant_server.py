"""``de-assist index`` against a real Qdrant server (the CI ``assist`` job's service container).

Local mode covers the logic; this checks what only a server does: the HTTP client, aliases
switched by ``--rebuild`` on the server, and the index read back by a second process-like client.
Skipped unless ``QDRANT_URL`` is set. Each run uses its own collection prefix and drops what it
made.
"""

from __future__ import annotations

import asyncio
import json
import os
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
import yaml
from qdrant_client import QdrantClient
from typer.testing import CliRunner, Result

from de_assist.cli import app
from de_assist.config import load_config
from de_assist.retrieval.search import build_doc_index
from de_assist.settings import AssistSettings

pytestmark = [
    pytest.mark.qdrant_server,
    pytest.mark.skipif(not os.environ.get("QDRANT_URL"), reason="needs QDRANT_URL"),
]

REPO = Path(__file__).resolve().parents[3]
DOCS = ("docs/e1/runbooks/backfill.md", "docs/guide/troubleshooting.md")


@pytest.fixture
def server_config(tmp_path: Path) -> Iterator[Path]:
    """configs/assist.yaml with the offline profile pointed at the server, own prefix."""
    data = yaml.safe_load((REPO / "configs" / "assist.yaml").read_text())
    prefix = f"t{uuid.uuid4().hex[:10]}"
    data["profiles"]["offline"]["qdrant"] = {"location": "server", "collection_prefix": prefix}
    path = tmp_path / "configs" / "assist.yaml"
    path.parent.mkdir()
    path.write_text(yaml.safe_dump(data))
    yield path
    client = QdrantClient(url=os.environ["QDRANT_URL"], api_key=os.environ.get("QDRANT_API_KEY"))
    for alias in client.get_aliases().aliases:
        if alias.alias_name.startswith(prefix):
            client.delete_collection(alias.collection_name)
    for c in client.get_collections().collections:
        if c.name.startswith(prefix):
            client.delete_collection(c.name)


def _cli(config: Path, *args: str) -> Result:
    env = {"ASSIST_PROFILE": "offline", "ASSIST_CONFIG": str(config)}
    return CliRunner().invoke(app, list(args), env=env)


def _json(result: Result) -> Any:
    assert result.exit_code == 0, result.output
    return json.loads(result.stdout)


def test_index_rebuild_and_search_on_a_qdrant_server(server_config: Path) -> None:
    # paths are repo-relative to the repo of the config file: give them absolute
    paths = [str(REPO / d) for d in DOCS]
    first = _json(_cli(server_config, "index", *paths, "--json"))
    assert first["files_indexed"] == 2 and first["files_failed"] == 0 and first["chunks"] > 0
    again = _json(_cli(server_config, "index", *paths, "--json"))
    assert again["files_unchanged"] == 2 and again["files_indexed"] == 0
    rebuilt = _json(_cli(server_config, "index", *paths, "--rebuild", "--json"))
    assert rebuilt["rebuilt"] is True and rebuilt["files_indexed"] == 2

    settings = AssistSettings.from_env(
        {
            "ASSIST_PROFILE": "offline",
            "ASSIST_CONFIG": str(server_config),
            "QDRANT_URL": os.environ["QDRANT_URL"],
            "QDRANT_API_KEY": os.environ.get("QDRANT_API_KEY", ""),
        }
    )
    config = load_config(settings=settings)
    assert config.qdrant.location == "server"

    async def search() -> tuple[list[Any], dict[str, Any]]:
        idx = build_doc_index(config, settings, repo_root=REPO)
        try:
            chunks = await idx.search("how do I backfill a date range", top_k=3)
            return chunks, await idx.stats()
        finally:
            await idx.store.client.close()

    chunks, stats = asyncio.run(search())
    assert chunks and {c.doc_key for c in chunks} <= set(DOCS)
    assert stats["exists"] and stats["documents"] == 2
    assert stats["physical"] != stats["collection"]  # the alias points at the rebuilt one
