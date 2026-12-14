"""Run versioned SQL files: idempotent DDL folders and parameterised build files.

Gold tables of API pipelines are plain SQL: ``ddl/NNN_name.sql`` files (``CREATE TABLE IF NOT
EXISTS``, ``CREATE OR REPLACE VIEW``) applied in name order, and ``refresh/name.sql`` files that
refresh a table from silver, taking named parameters such as ``%(since_run_id)s``. Inside these
files a literal ``%`` must be written ``%%``.
"""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import Any

import psycopg

from de_core.errors import ConfigError


def find_repo_root(start: Path | None = None) -> Path:
    """The nearest parent holding ``pyproject.toml`` (the current directory if none)."""
    here = (start or Path.cwd()).resolve()
    for candidate in [here, *here.parents]:
        if (candidate / "pyproject.toml").exists():
            return candidate
    return Path.cwd()


def resolve_path(path: str | Path, base: Path | None = None) -> Path:
    """An absolute path: as given if absolute, else relative to ``base`` (the repo root)."""
    p = Path(path)
    return p if p.is_absolute() else (base or find_repo_root()) / p


def apply_sql_dir(conn: psycopg.Connection, directory: str | Path) -> list[str]:
    """Execute every ``*.sql`` file in ``directory`` in name order; returns the file names."""
    folder = Path(directory)
    if not folder.is_dir():
        raise ConfigError(f"SQL folder {folder} does not exist")
    files = sorted(folder.glob("*.sql"))
    with conn.transaction():
        for file in files:
            conn.execute(file.read_text(encoding="utf-8").encode())
    return [f.name for f in files]


def run_sql_file(
    conn: psycopg.Connection, path: str | Path, params: Mapping[str, Any] | None = None
) -> int:
    """Execute one SQL file (statements separated by ``;``) with named parameters.

    Returns the summed row counts of the statements that report one.
    """
    file = Path(path)
    try:
        text = file.read_text(encoding="utf-8")
    except OSError as exc:
        raise ConfigError(f"cannot read SQL file {file}: {exc}") from exc
    total = 0
    with conn.cursor() as cur:
        for statement in split_statements(text):
            cur.execute(statement.encode(), dict(params) if params else None)
            if cur.rowcount and cur.rowcount > 0:
                total += cur.rowcount
    return total


def split_statements(text: str) -> list[str]:
    """Split on ``;`` at line ends, ignoring comment-only chunks (no ``;`` inside literals)."""
    chunks = [c.strip() for c in text.split(";\n")]
    out = []
    for chunk in chunks:
        body = "\n".join(
            line for line in chunk.splitlines() if not line.strip().startswith("--")
        ).strip()
        if body:
            out.append(chunk.rstrip(";").strip())
    return out
