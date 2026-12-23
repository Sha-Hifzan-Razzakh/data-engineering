"""The files that run Assist agree with each other: compose overlay, Inspector image, Makefile,
CI job, DAG, and the user guide (which documents every command)."""

from __future__ import annotations

import re
import subprocess
from pathlib import Path
from typing import Any

import pytest
import typer
import yaml

from de_assist.cli import app

ROOT = Path(__file__).resolve().parents[3]
GUIDE = ROOT / "docs" / "guide" / "assist-user-guide.md"


def _yaml(path: str) -> Any:
    return yaml.safe_load((ROOT / path).read_text())


def test_compose_overlay_adds_qdrant_and_turns_assist_on_in_the_inspector() -> None:
    compose = _yaml("docker-compose.assist.yml")
    qdrant = compose["services"]["qdrant"]
    assert qdrant["image"].startswith("qdrant/qdrant:")
    assert "6333:6333" in qdrant["ports"]
    assert "qdrantdata:/qdrant/storage" in qdrant["volumes"]
    assert "qdrantdata" in compose["volumes"]
    inspector = compose["services"]["inspector"]
    assert inspector["build"]["args"]["EXTRAS"] == "api,assist"
    env = inspector["environment"]
    assert env["ASSIST_ENABLED"] == "true"
    assert env["QDRANT_URL"] == "http://qdrant:6333"
    assert "@postgres:5432/" in env["ASSIST_DSN"]  # the compose service, never localhost
    assert {"OPENROUTER_API_KEY", "OPENAI_API_KEY", "ASSIST_PROFILE"} <= set(env)
    # the base Inspector file still builds the image without the extra
    base = _yaml("docker-compose.inspector.yml")["services"]["inspector"]
    assert "args" not in base["build"]


def test_inspector_image_installs_assist_only_with_the_extra() -> None:
    dockerfile = (ROOT / "inspector" / "Dockerfile").read_text()
    assert "ARG EXTRAS=api\n" in dockerfile
    assert 'pip install --no-cache-dir ".[${EXTRAS}]"' in dockerfile
    copies = {line.split()[1] for line in dockerfile.splitlines() if line.startswith("COPY ")}
    assert {"de_assist", "configs/assist.yaml", "docs", "contracts", "specs"} <= copies
    assert "ASSIST_CONFIG=/opt/repo/configs/assist.yaml" in dockerfile
    # the cache the compose volume mounts exists in the image, owned by the app user
    assert "mkdir -p /home/inspector/.cache/de_assist" in dockerfile


def test_make_targets() -> None:
    makefile = (ROOT / "Makefile").read_text()
    phony = " ".join(makefile.split("\n\n")[0].split())
    for target in ("assist-install", "assist-index", "assist-up", "assist-demo"):
        assert re.search(rf"^{target}:", makefile, re.M), target
        assert target in phony, target
    assert 'pip install -e ".[dev,api,assist]"' in makefile
    assert re.search(r"^install:\n\tpip install -e \"\.\[dev,api\]\"$", makefile, re.M)


@pytest.mark.parametrize("target", ["assist-install", "assist-index", "assist-up", "assist-demo"])
def test_make_targets_expand(target: str) -> None:
    if subprocess.run(["which", "make"], capture_output=True, check=False).returncode:
        pytest.skip("make not installed")
    out = subprocess.run(
        ["make", "-n", target], cwd=ROOT, capture_output=True, text=True, check=True
    ).stdout
    assert out.strip()
    if target == "assist-demo":
        assert "ASSIST_PROFILE=offline" in out and "--qdrant-path" in out
        assert "recipe run --scheduled" in out


def test_ci_assist_job_has_a_qdrant_service_and_runs_the_smoke() -> None:
    ci = _yaml(".github/workflows/ci.yml")
    job = ci["jobs"]["assist"]
    assert job["services"]["qdrant"]["image"].startswith("qdrant/qdrant")
    assert "postgres" in job["services"]
    script = "\n".join(str(step.get("run", "")) for step in job["steps"])
    for needle in (
        "-m qdrant_server",
        "de-inspect demo",
        "engine db upgrade",
        "de-assist index",
        "de-assist ask",
        "de-assist recipe run --scheduled",
        "/api/v1/assist/health",
        "/api/v1/assist/ask",
        "docker-compose.assist.yml",
    ):
        assert needle in script, needle
    compose_qdrant = _yaml("docker-compose.assist.yml")["services"]["qdrant"]["image"]
    assert job["services"]["qdrant"]["image"] == compose_qdrant  # one Qdrant version


def _commands(group: typer.Typer, prefix: str = "") -> list[str]:
    out = [f"{prefix}{c.name or c.callback.__name__}" for c in group.registered_commands]  # type: ignore[union-attr]
    for sub in group.registered_groups:
        assert sub.typer_instance is not None
        out += _commands(sub.typer_instance, f"{prefix}{sub.name} ")
    return out


def test_the_user_guide_documents_every_command_and_is_linked() -> None:
    guide = GUIDE.read_text()
    for command in _commands(app):
        assert f"de-assist {command}" in guide, command
    for option in ("--as-of", "--no-recipe-runs", "--conversation", "--scheduled", "--no-reuse"):
        assert option in guide
    for target in ("assist-install", "assist-index", "assist-up", "assist-demo"):
        assert target in guide
    assert "assist-user-guide.md" in (ROOT / "docs" / "guide" / "README.md").read_text()
    assert "docs/guide/assist-user-guide.md" in (ROOT / "README.md").read_text()
    ops = (ROOT / "docs" / "guide" / "operations-manual.md").read_text()
    assert "GRANT USAGE, CREATE ON SCHEMA assist, analytics" in ops
    assert "ALTER DEFAULT PRIVILEGES" in ops
