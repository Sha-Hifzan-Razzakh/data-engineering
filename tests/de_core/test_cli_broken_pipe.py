"""Known issue A10: a reader that closes the pipe early (``| head``) is not a failure.

Each command runs in a subprocess whose stdout is a pipe closed before the command writes, so
its first flush meets EPIPE (Python ignores SIGPIPE, so that is a ``BrokenPipeError``). Before
the fix the root group reported ``error: BrokenPipeError`` and exited 4.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


def _closed_early(*args: str) -> subprocess.CompletedProcess[bytes]:
    # plain help text (no rich): rich handles its own broken pipe and exits 1
    env = {**os.environ, "TYPER_USE_RICH": "0", "DE_DEBUG": ""}
    proc = subprocess.Popen(
        [sys.executable, "-m", *args],
        cwd=ROOT,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    assert proc.stdout is not None and proc.stderr is not None
    proc.stdout.close()  # the reader is gone before the first line
    err = proc.stderr.read()
    proc.stderr.close()
    code = proc.wait(timeout=120)
    return subprocess.CompletedProcess(proc.args, code, b"", err)


@pytest.mark.parametrize(
    "args",
    [
        ("de_assist.cli", "queries", "list"),
        ("de_assist.cli", "queries", "list", "--json"),
        ("de_assist.cli", "--help"),
        ("de_core.inspect.cli", "demo", "--help"),
        ("de_core.cli", "--help"),
    ],
    ids=["de-assist queries list", "de-assist --json", "de-assist help", "de-inspect", "engine"],
)
def test_closed_pipe_exits_quietly_with_0(args: tuple[str, ...]) -> None:
    done = _closed_early(*args)
    assert done.returncode == 0, done.stderr.decode()
    assert done.stderr == b"", done.stderr.decode()


def test_the_output_is_unchanged_when_the_reader_reads_it_all() -> None:
    done = subprocess.run(
        [sys.executable, "-m", "de_assist.cli", "queries", "list"],
        cwd=ROOT,
        capture_output=True,
        check=False,
        timeout=120,
    )
    assert done.returncode == 0 and b"run_list" in done.stdout
