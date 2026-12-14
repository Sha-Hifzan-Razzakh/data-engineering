"""``python -m`` check tools honour ``--help`` without connecting anywhere (E7).

Each tool runs as a real subprocess with every endpoint pointed at a closed port: before the fix
``--help`` was ignored and the tool tried to connect (or ran its checks); now it prints usage and
exits 0. An unknown option exits 64 (EX_USAGE), never 2, which means "nothing to do".
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]

MODULES = [
    "e1.contracts.policy",
    "streaming.smoke",
    "streaming.cdc_smoke",
    "streaming.ops.price_e2e",
]

#: Nothing listens on port 1, so a tool that tries to connect fails instead of exiting 0.
UNREACHABLE = {
    "E1BANK_DSN": "postgresql://nobody@127.0.0.1:1/nothing?connect_timeout=1",
    "KAFKA_BOOTSTRAP": "127.0.0.1:1",
    "SCHEMA_REGISTRY_URL": "http://127.0.0.1:1",
    "CONNECT_URL": "http://127.0.0.1:1",
    "RABBITMQ_URL": "http://127.0.0.1:1",
}


def _run(module: str, *args: str) -> subprocess.CompletedProcess[str]:
    env = {**os.environ, **UNREACHABLE}
    return subprocess.run(
        [sys.executable, "-m", module, *args],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )


@pytest.mark.parametrize("module", MODULES)
@pytest.mark.parametrize("flag", ["--help", "-h"])
def test_help_prints_usage_and_exits_0(module: str, flag: str) -> None:
    result = _run(module, flag)
    assert result.returncode == 0, result.stderr
    assert result.stdout.startswith(f"usage: python -m {module}")
    assert "policy ok" not in result.stdout  # the policy check did not run


@pytest.mark.parametrize("module", MODULES)
def test_unknown_option_is_a_usage_error(module: str) -> None:
    result = _run(module, "--no-such-option")
    assert result.returncode == 64
    assert "unrecognized arguments: --no-such-option" in result.stderr
