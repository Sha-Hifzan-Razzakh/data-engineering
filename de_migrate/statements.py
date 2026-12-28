"""Which SQL a migration may run.

:func:`problems` reads SQL text, so it works on a new revision's string literals before anything
runs and on the statements a migration really sent (which also catches SQL assembled at run
time).
"""

from __future__ import annotations

import ast
import re
from collections.abc import Iterator
from pathlib import Path

_ALLOWED = (
    "alter table",
    "alter index",
    "alter materialized view",
    "alter view",
    "alter sequence",
    "alter function",
    "comment on",
    "create",
    "drop table",
    "drop index",
    "drop view",
    "drop materialized view",
    "drop function",
    "drop trigger",
    "drop sequence",
    "do",
    "insert into",
    "lock table",
    "refresh materialized view",
    "select",
    "set",
    "show",
    "update",
    "with",
)
_DENIED: tuple[tuple[re.Pattern[str], str], ...] = (
    # ON DELETE / ON UPDATE CASCADE belongs to a foreign key and drops nothing now
    (re.compile(r"(?<!on delete )(?<!on update )\bcascade\b"), "CASCADE drops objects unnamed"),
    (re.compile(r"\btruncate\b"), "TRUNCATE empties a table"),
    (re.compile(r"\bdelete from\b"), "DELETE removes rows"),
    (re.compile(r"\bdrop (schema|database|role|owned)\b"), "drops more than a table"),
    (re.compile(r"\b(create|alter) (role|user|system|database)\b"), "changes the server"),
    (re.compile(r"\bsession_replication_role\b"), "switches triggers and keys off"),
    (re.compile(r"\bdisable trigger\b"), "switches a trigger off"),
    (re.compile(r"\bcopy\b.+\b(from|to) (program|')"), "reads or writes files"),
)
_TOKEN = re.compile(
    r"--[^\n]*|/\*.*?\*/|(?P<tag>\$[A-Za-z_]*\$).*?(?P=tag)|'(?:[^']|'')*'|\"[^\"]*\"|;|.",
    re.S,
)


def split(text: str) -> list[str]:
    """The statements of a SQL script, comments removed; quoted semicolons do not split."""
    out, current = [], ""
    for m in _TOKEN.finditer(text):
        tok = m.group()
        if tok == ";":
            out.append(current)
            current = ""
        elif tok.startswith(("--", "/*")):
            current += " "
        else:
            current += tok
    out.append(current)
    return [s.strip() for s in out if s.strip()]


def _bare(statement: str) -> str:
    """Lower case, single spaces, without the text of string literals (a comment's words)."""
    is_do = statement.lower().lstrip().startswith("do")
    text = statement if is_do else re.sub(r"'(?:[^']|'')*'", "''", statement)
    return re.sub(r"\s+", " ", text).strip().lower()


def denied(statement: str) -> list[str]:
    """Reasons a statement (or a fragment of one) is refused, whatever it starts with."""
    bare = _bare(statement)
    return [reason for pattern, reason in _DENIED if pattern.search(bare)]


def problems(text: str) -> list[str]:
    """Everything wrong with a SQL script: a kind of statement not allowed, or a denied part."""
    out = []
    for statement in split(text):
        short = " ".join(statement.split())[:90]
        out += [f"{reason}: {short}" for reason in denied(statement)]
        if not re.match(rf"(?:{'|'.join(_ALLOWED)})\b", _bare(statement)):
            out.append(f"statement type not allowed: {short}")
    return out


def _literals(tree: ast.Module) -> Iterator[ast.Constant]:
    docs = {
        id(node.body[0].value)
        for node in ast.walk(tree)
        if isinstance(node, ast.Module | ast.FunctionDef | ast.ClassDef)
        and node.body
        and isinstance(node.body[0], ast.Expr)
    }
    for node in ast.walk(tree):
        if isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in docs:
            yield node


def literals(path: Path) -> list[str]:
    """The string literals of a revision, docstrings left out; an f-string is one piece."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    parts = {id(v) for n in ast.walk(tree) if isinstance(n, ast.JoinedStr) for v in ast.walk(n)}
    out = [str(node.value) for node in _literals(tree) if id(node) not in parts]
    for node in ast.walk(tree):
        if isinstance(node, ast.JoinedStr):
            out.append(
                "".join(str(v.value) if isinstance(v, ast.Constant) else "?" for v in node.values)
            )
    return out


def revision_problems(path: Path) -> list[str]:
    """Denied SQL in a revision's string literals (docstrings and comments don't count)."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    return [
        f"{path.name}:{node.lineno}: {reason}"
        for node in _literals(tree)
        for reason in denied(str(node.value))
    ]
