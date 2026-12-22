"""Readers: Markdown, YAML and SQL files -> blocks with a section path (SPEC section 6.2).

A block is the unit the section-aware parser chunks: a heading, a paragraph, a table, a code
fence, or one YAML item. Replaces policy-intel's PDF / DOCX extraction (``PolicyFileReader``):
the corpus here is the repo's own docs and configs.

* Markdown: one block per heading / paragraph / table / code fence; the section is the heading
  trail (``Getting started > 3. Start Postgres``, joined with U+203A).
* YAML: leading comments are a paragraph; every top-level key starts a section (a heading block);
  a list of mappings gives one block per item, and an item's own lists of mappings recurse, so
  the section is the key trail (``entities > transaction > columns``). An item is named by its
  ``name`` / ``id`` / ``dag_id`` / ``task_id`` / ``entity`` key when it has one.
* SQL: the file is one code block.

Bump ``READER_VERSION`` whenever the blocks change: it is part of the index fingerprint.
"""

from __future__ import annotations

import re
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

import yaml

READER_VERSION = "md-yaml-1"
SEP = " \u203a "  # the trail separator: "Getting started \u203a 3. Start Postgres"
BlockKind = Literal["heading", "paragraph", "table", "code", "yaml"]
SUFFIXES = (".md", ".markdown", ".yaml", ".yml", ".sql")

_HEADING = re.compile(r"^(#{1,6})\s+(.*?)\s*#*\s*$")
_FENCE = re.compile(r"^\s*(```+|~~~+)")
_TABLE_ROW = re.compile(r"^\s*\|")
_IMAGE_ONLY = re.compile(r"^\s*!\[[^\]]*\]\([^)]*\)\s*$")
_HTML_COMMENT = re.compile(r"<!--.*?-->", re.S)
_NAME_KEYS = ("name", "id", "dag_id", "task_id", "entity")


@dataclass(frozen=True)
class Block:
    text: str
    kind: BlockKind
    section: str | None
    """Heading or key trail joined with ``SEP``."""


# --------------------------------------------------------------------------- markdown
def _front_matter(lines: list[str]) -> int:
    """Lines of a leading ``---`` front matter block (0 when there is none)."""
    if lines and lines[0].strip() == "---":
        for i in range(1, len(lines)):
            if lines[i].strip() in ("---", "..."):
                return i + 1
    return 0


def read_markdown(text: str) -> list[Block]:
    text = _HTML_COMMENT.sub("", text)
    lines = text.splitlines()
    i = _front_matter(lines)
    trail: list[tuple[int, str]] = []
    blocks: list[Block] = []
    para: list[str] = []

    def section() -> str | None:
        return SEP.join(t for _, t in trail) or None

    def flush_para() -> None:
        if para:
            body = "\n".join(para).strip()
            if body:
                blocks.append(Block(body, "paragraph", section()))
            para.clear()

    while i < len(lines):
        line = lines[i]
        fence = _FENCE.match(line)
        if fence:
            flush_para()
            marker = fence.group(1)
            body = [line]
            i += 1
            while i < len(lines) and not lines[i].strip().startswith(marker):
                body.append(lines[i])
                i += 1
            if i < len(lines):
                body.append(lines[i])
            blocks.append(Block("\n".join(body), "code", section()))
            i += 1
            continue
        heading = _HEADING.match(line)
        if heading:
            flush_para()
            level, title = len(heading.group(1)), heading.group(2).strip()
            trail = [(lv, t) for lv, t in trail if lv < level] + [(level, title)]
            blocks.append(Block(title, "heading", section()))
            i += 1
            continue
        if _TABLE_ROW.match(line):
            flush_para()
            rows = []
            while i < len(lines) and _TABLE_ROW.match(lines[i]):
                rows.append(lines[i].strip())
                i += 1
            blocks.append(Block("\n".join(rows), "table", section()))
            continue
        if not line.strip() or _IMAGE_ONLY.match(line):
            flush_para()
        else:
            para.append(line.rstrip())
        i += 1
    flush_para()
    return blocks


# --------------------------------------------------------------------------- yaml
def _dump(value: Any) -> str:
    out = yaml.safe_dump(
        value, sort_keys=False, allow_unicode=True, width=100, default_flow_style=None
    )
    text = str(out).strip()
    return text[: -len("...")].strip() if text.endswith("\n...") else text


def _entry(key: Any, value: Any) -> str:
    """``key: value`` in block style (PyYAML would print a one-scalar mapping as ``{k: v}``)."""
    if isinstance(value, dict | list):
        return _dump({key: value})
    return f"{key}: {_dump(value)}"


def _is_item_list(value: Any) -> bool:
    return isinstance(value, list) and bool(value) and all(isinstance(v, dict) for v in value)


def _item_name(item: dict[str, Any]) -> str | None:
    for key in _NAME_KEYS:
        value = item.get(key)
        if isinstance(value, str | int) and not isinstance(value, bool) and str(value).strip():
            return str(value)
    return None


def _items(items: list[dict[str, Any]], trail: list[str], depth: int) -> Iterator[Block]:
    for item in items:
        name = _item_name(item)
        here = [*trail, name] if name else trail
        simple = {k: v for k, v in item.items() if not (_is_item_list(v) and depth < 3)}
        if simple:
            yield Block(_dump(simple), "yaml", SEP.join(here))
        for key, value in item.items():
            if _is_item_list(value) and depth < 3:
                yield from _items(value, [*here, str(key)], depth + 1)


def _leading_comments(text: str) -> str:
    out: list[str] = []
    for line in text.splitlines():
        stripped = line.strip()
        if stripped.startswith("#"):
            out.append(stripped.lstrip("#").strip())
        elif stripped and stripped != "---":
            break
    return " ".join(x for x in out if x)


def read_yaml(text: str) -> list[Block]:
    blocks: list[Block] = []
    comments = _leading_comments(text)
    if comments:
        blocks.append(Block(comments, "paragraph", None))
    for doc in yaml.safe_load_all(text):
        if isinstance(doc, dict):
            for key, value in doc.items():
                name = str(key)
                if _is_item_list(value):
                    blocks.append(Block(name, "heading", name))
                    blocks.extend(_items(value, [name], 1))
                elif isinstance(value, dict) and any(_is_item_list(v) for v in value.values()):
                    blocks.append(Block(name, "heading", name))
                    blocks.extend(_items([value], [name], 1))
                elif "\n" in _entry(key, value):
                    blocks.append(Block(name, "heading", name))
                    blocks.append(Block(_entry(key, value), "yaml", name))
                else:  # one line: the file's header; neighbouring lines share a chunk
                    blocks.append(Block(_entry(key, value), "yaml", None))
        elif _is_item_list(doc):
            blocks.extend(_items(doc, [], 1))
        elif doc is not None:
            blocks.append(Block(_dump(doc), "yaml", None))
    return blocks


# --------------------------------------------------------------------------- files
def read_text(text: str, suffix: str) -> list[Block]:
    """Blocks of a file's text, by its suffix."""
    s = suffix.lower()
    if s in (".md", ".markdown"):
        return read_markdown(text)
    if s in (".yaml", ".yml"):
        return read_yaml(text)
    if s == ".sql":
        return [Block(text.strip(), "code", None)] if text.strip() else []
    raise ValueError(f"no reader for {suffix!r} files (supported: {', '.join(SUFFIXES)})")


def read_file(path: str | Path) -> list[Block]:
    p = Path(path)
    return read_text(p.read_text(encoding="utf-8"), p.suffix)


def title_of(path: str | Path, blocks: list[Block]) -> str:
    """A Markdown file's first heading; the file name for everything else."""
    p = Path(path)
    if p.suffix.lower() in (".md", ".markdown"):
        first = next((b for b in blocks if b.kind == "heading"), None)
        if first is not None:
            return first.text
    return p.name
