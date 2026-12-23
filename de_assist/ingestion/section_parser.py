"""SectionAwareNodeParser: blocks -> chunks that never mix sections (policy-intel, adapted).

Rules, in order:

1. A heading starts a new chunk, unless the open chunk is still below ``min_tokens``; then the
   tiny section is carried forward instead of becoming a fragment.
2. Paragraphs accumulate up to ``chunk_size`` tokens; the next chunk of the SAME section starts
   with a ``chunk_overlap``-token tail of the previous one (never the tail of a table).
3. An oversized paragraph or code block is split by a token window; an oversized table is split
   by rows with its header row (and the ``|---|`` line) repeated, so a value is never separated
   from its column label.
4. The section is NOT pasted into the text: it is chunk metadata and reaches the embedding
   through ``chunking.embed_metadata_keys``.

Changed from policy-intel: no pages, Markdown pipe tables instead of ``[Table]`` captions, and a
chunk's section is the trail its blocks share (``entities > transaction > columns`` for a chunk
of column items), not a list of every section.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

from llama_index.core.node_parser import NodeParser
from llama_index.core.schema import BaseNode, NodeRelationship, RelatedNodeInfo, TextNode
from pydantic import Field

from de_assist.ingestion.reader import SEP, Block
from de_assist.ingestion.tokens import Tokenizer, get_tokenizer

_SEPARATOR = ("|-", "| -", "|:", "| :")


@dataclass(frozen=True)
class Chunk:
    text: str
    sections: tuple[str, ...]

    @property
    def section(self) -> str | None:
        """The trail every block of the chunk shares; the first section when they share none."""
        if not self.sections:
            return None
        split = [s.split(SEP) for s in self.sections]
        common: list[str] = []
        for parts in zip(*split, strict=False):
            if len(set(parts)) != 1:
                break
            common.append(parts[0])
        return SEP.join(common) if common else self.sections[0]


@dataclass
class _Buffer:
    texts: list[str] = field(default_factory=list)
    sections: list[str] = field(default_factory=list)
    tokens: int = 0
    last_kind: str = ""

    def add(self, text: str, tokens: int, section: str | None, kind: str) -> None:
        self.texts.append(text)
        self.tokens += tokens
        self.last_kind = kind
        if section and section not in self.sections:
            self.sections.append(section)


def _is_separator(row: str) -> bool:
    compact = row.replace(" ", "")
    return compact.startswith(_SEPARATOR) and set(compact) <= set("|-: ")


class SectionAwareNodeParser(NodeParser):
    chunk_size: int = Field(default=600, gt=0, description="Target chunk size in tokens")
    chunk_overlap: int = Field(default=80, ge=0, description="Tokens shared within a section")
    min_tokens: int = Field(default=20, ge=0, description="Smaller sections are carried forward")
    tokenizer: str = Field(default="words", description="tiktoken | words")

    @classmethod
    def class_name(cls) -> str:
        return "SectionAwareNodeParser"

    @property
    def token_counter(self) -> Tokenizer:
        return get_tokenizer(self.tokenizer)

    def _parse_nodes(
        self, nodes: Sequence[BaseNode], show_progress: bool = False, **kwargs: Any
    ) -> list[BaseNode]:
        """LlamaIndex entry point: block documents (metadata ``block_kind``, ``section``,
        ``doc_key``, ``doc_version``) -> one ``TextNode`` per chunk, grouped per file version."""
        groups: dict[str, list[BaseNode]] = {}
        for n in nodes:
            ref = f"{n.metadata.get('doc_key')}@{n.metadata.get('doc_version')}"
            groups.setdefault(ref, []).append(n)
        out: list[BaseNode] = []
        for ref, items in groups.items():
            items.sort(key=lambda b: int(b.metadata.get("block_index", 0)))
            meta = {k: items[0].metadata.get(k) for k in ("doc_key", "doc_version")}
            blocks = [
                Block(
                    b.get_content(),
                    b.metadata.get("block_kind", "paragraph"),
                    b.metadata.get("section"),
                )
                for b in items
            ]
            for chunk in self.chunk_blocks(blocks):
                node = TextNode(text=chunk.text, metadata={**meta, "section": chunk.section})
                node.relationships[NodeRelationship.SOURCE] = RelatedNodeInfo(node_id=ref)
                out.append(node)
        return out

    # ------------------------------------------------------------------ the algorithm
    def chunk_blocks(self, blocks: Sequence[Block]) -> list[Chunk]:
        tok = self.token_counter
        chunks: list[Chunk] = []
        buf = _Buffer()

        def flush() -> None:
            nonlocal buf
            if buf.texts:
                chunks.append(Chunk("\n\n".join(buf.texts), tuple(buf.sections)))
            buf = _Buffer()

        for block in blocks:
            if block.kind == "heading":
                if buf.tokens >= self.min_tokens:
                    flush()
                if buf.texts:  # tiny previous section: carry it, keep the heading inline
                    buf.add(block.text, tok.count(block.text), block.section, block.kind)
                elif block.section:
                    buf.sections = [block.section]
                continue

            tokens = tok.count(block.text)
            if tokens > self.chunk_size:
                flush()
                if block.kind == "table":
                    pieces = self.split_table(block.text)
                else:
                    pieces = tok.split(block.text, self.chunk_size, self.chunk_overlap)
                section = (block.section,) if block.section else ()
                chunks.extend(Chunk(p, section) for p in pieces)
                continue

            if buf.tokens + tokens > self.chunk_size and buf.texts:
                carried = list(buf.sections)
                # overlap carries the end of the previous text, never part of a table: half a row
                # with no header misleads more than it helps
                tail = (
                    ""
                    if buf.last_kind == "table"
                    else tok.tail("\n\n".join(buf.texts), self.chunk_overlap)
                )
                flush()
                if block.section in carried and tail:
                    buf.add(tail, tok.count(tail), block.section, "paragraph")
            buf.add(block.text, tokens, block.section, block.kind)

        flush()
        return [c for c in chunks if c.text.strip()]

    def split_table(self, text: str) -> list[str]:
        """Split a long pipe table by rows; every piece repeats the header row and the ``|---|``
        line, so a piece read alone still says which column is which."""
        tok = self.token_counter
        rows = text.split("\n")
        n_head = 2 if len(rows) > 1 and _is_separator(rows[1]) else 1
        header, body = "\n".join(rows[:n_head]), rows[n_head:]
        budget = max(1, self.chunk_size - tok.count(header))
        pieces: list[str] = []
        current: list[str] = []
        used = 0
        for row in body:
            t = tok.count(row)
            if current and used + t > budget:
                pieces.append("\n".join([header, *current]))
                current, used = [], 0
            current.append(row)
            used += t
        if current:
            pieces.append("\n".join([header, *current]))
        return pieces or [text]
