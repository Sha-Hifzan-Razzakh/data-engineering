"""Every SQL file a pipeline spec names under ``gold:`` exists in the repo."""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

REPO = Path(__file__).resolve().parents[2]
SPECS = sorted((REPO / "specs").rglob("pipeline.yaml"))


@pytest.mark.parametrize("spec", SPECS, ids=lambda p: str(p.relative_to(REPO / "specs")))
def test_gold_build_and_ddl_files_exist(spec: Path) -> None:
    doc = yaml.safe_load(spec.read_text(encoding="utf-8")) or {}
    missing = [
        f"{g['table']}.{key}: {g[key]}"
        for g in doc.get("gold") or []
        for key in ("build", "ddl")
        if g.get(key) and not (REPO / g[key]).exists()
    ]
    assert missing == []
