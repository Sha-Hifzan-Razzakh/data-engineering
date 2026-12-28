"""Throwaway databases and a worktree of the base revision, all removed at the end.

Every database this module creates is named ``demig_<run id>_<purpose>`` and only those names are
ever dropped, so a server that also holds real databases is safe to use. Code from a tree (the
base revision or the change) runs in a subprocess with that tree first on the import path; see
``_inside.py``.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from types import TracebackType
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import psycopg
from psycopg import sql

from de_core.errors import CommandUsageError

INSIDE = Path(__file__).with_name("_inside.py")
PREFIX = "demig_"
#: Never passed on: a gate must not reach a configured database or a paid service.
_DROPPED_ENV = ("E1BANK_", "E1_", "INSPECT_", "ASSIST_", "AIRFLOW_", "PG", "PYTHONPATH")
_DROPPED_SUFFIX = ("_API_KEY", "_TOKEN", "_PASSWORD", "_SECRET", "_DSN")


@dataclass(frozen=True)
class Result:
    """One finished command: its exit code and everything it printed."""

    code: int
    output: str

    def tail(self, lines: int = 12) -> list[str]:
        return [ln for ln in self.output.splitlines() if ln.strip()][-lines:]


def clean_env(tree: Path, extra: Mapping[str, str] | None = None) -> dict[str, str]:
    """The caller's environment without DSNs and keys, importing from ``tree`` first."""
    env = {
        k: v
        for k, v in os.environ.items()
        if not k.startswith(_DROPPED_ENV) and not k.endswith(_DROPPED_SUFFIX)
    }
    return env | {"PYTHONPATH": str(tree), **(extra or {})}


def run(
    args: Sequence[str],
    tree: Path,
    *,
    env: Mapping[str, str] | None = None,
    timeout: float = 1200,
) -> Result:
    """Run a command in ``tree``; a timeout or a missing program is a failed result."""
    try:
        done = subprocess.run(
            list(args),
            cwd=tree,
            env=clean_env(tree, env),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=timeout,
        )
    except subprocess.TimeoutExpired:
        return Result(124, f"timed out after {timeout:.0f} s: {' '.join(args)}")
    except FileNotFoundError as exc:
        return Result(127, f"program not found: {exc.filename}")
    return Result(done.returncode, done.stdout)


def git(tree: Path, *args: str) -> str:
    """The output of a git command in ``tree``; raises when git fails."""
    done = subprocess.run(["git", *args], cwd=tree, capture_output=True, text=True)
    if done.returncode != 0:
        raise CommandUsageError(f"git {' '.join(args)}: {done.stderr.strip()}")
    return done.stdout.strip()


def with_database(dsn: str, name: str) -> str:
    """``dsn`` pointing at another database on the same server."""
    parts = urlsplit(dsn)
    if parts.scheme not in ("postgresql", "postgres") or not parts.netloc:
        raise CommandUsageError("the server DSN must be a postgresql://host/... URL")
    return urlunsplit(parts._replace(path=f"/{name}"))


@dataclass
class Sandbox:
    """The databases and worktree of one check; use it as a context manager."""

    server_dsn: str
    head: Path
    base_ref: str
    run_id: str = field(default_factory=lambda: uuid.uuid4().hex[:8])
    base: Path = field(init=False)
    base_sha: str = field(init=False)
    _databases: list[str] = field(default_factory=list, init=False)
    _tmp: tempfile.TemporaryDirectory[str] = field(init=False)

    def __enter__(self) -> Sandbox:
        with_database(self.server_dsn, "postgres")  # refuse a bad DSN before creating anything
        self.base_sha = git(self.head, "rev-parse", "--verify", f"{self.base_ref}^{{commit}}")
        self._tmp = tempfile.TemporaryDirectory(prefix="demig-", ignore_cleanup_errors=True)
        self.base = Path(self._tmp.name) / "base"
        git(self.head, "worktree", "add", "--detach", str(self.base), self.base_sha)
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        try:
            with psycopg.connect(self.server_dsn, autocommit=True) as conn:
                for name in self._databases:
                    conn.execute(
                        sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(
                            sql.Identifier(name)
                        )
                    )
        finally:
            subprocess.run(
                ["git", "worktree", "remove", "--force", str(self.base)],
                cwd=self.head,
                capture_output=True,
            )
            self._tmp.cleanup()

    def create(self, purpose: str, *, copy_of: str | None = None) -> str:
        """A new database, empty or a copy of another sandbox database; returns its DSN."""
        name = f"{PREFIX}{self.run_id}_{purpose}"
        with psycopg.connect(self.server_dsn, autocommit=True) as conn:
            if copy_of is None:
                stmt = sql.SQL("CREATE DATABASE {} ENCODING 'UTF8' TEMPLATE template0").format(
                    sql.Identifier(name)
                )
            else:
                source = urlsplit(copy_of).path.lstrip("/")
                stmt = sql.SQL("CREATE DATABASE {} TEMPLATE {}").format(
                    sql.Identifier(name), sql.Identifier(source)
                )
            conn.execute(stmt)
        self._databases.append(name)
        return with_database(self.server_dsn, name)

    def inside(self, tree: Path, command: str, dsn: str, *args: str) -> tuple[Result, Any]:
        """Run one ``_inside.py`` command with the code of ``tree``.

        Returns the result and the JSON the command reported (None when it failed first).
        """
        out = Path(self._tmp.name) / f"{uuid.uuid4().hex}.json"
        argv = [sys.executable, "-P", str(INSIDE), str(tree), str(out), command, dsn, *args]
        result = run(argv, tree)
        report = json.loads(out.read_text(encoding="utf-8")) if out.exists() else None
        return result, report
