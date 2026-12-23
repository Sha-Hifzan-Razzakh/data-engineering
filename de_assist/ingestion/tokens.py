"""Token counting and splitting: tiktoken (cl100k_base), or a word estimate.

tiktoken downloads its encoding file on first use. The offline profile asks for ``words`` so tests
never touch the network; ``tiktoken`` falls back to the estimate (with a warning) when the file
cannot be fetched. ``Tokenizer.name`` says which one is in use, and the index fingerprint includes
it, because the two chunk differently.
"""

from __future__ import annotations

import logging
import re
from functools import lru_cache
from typing import Any

log = logging.getLogger(__name__)
_WORD = re.compile(r"\S+\s*")
_RATIO = 1.33  # tokens per whitespace word, roughly, for English prose and code


class Tokenizer:
    def __init__(self, kind: str = "words") -> None:
        self._enc: Any = None
        if kind == "tiktoken":
            try:
                import tiktoken

                self._enc = tiktoken.get_encoding("cl100k_base")
            except Exception:  # encoding file not cached and no network
                log.warning("tiktoken unavailable: estimating tokens from words")

    @property
    def name(self) -> str:
        return "tiktoken-cl100k" if self._enc is not None else "words-1.33"

    def count(self, text: str) -> int:
        if self._enc is not None:
            return len(self._enc.encode(text, disallowed_special=()))
        return max(1, round(len(text.split()) * _RATIO)) if text.strip() else 0

    def split(self, text: str, size: int, overlap: int) -> list[str]:
        """Sliding window of ``size`` tokens sharing ``overlap`` tokens between windows."""
        step = max(1, size - overlap)
        if self._enc is not None:
            ids = self._enc.encode(text, disallowed_special=())
            pieces = [
                str(self._enc.decode(ids[i : i + size])).strip() for i in range(0, len(ids), step)
            ]
            return [p for p in pieces if p] or [text]
        words = _WORD.findall(text)
        w_size, w_step = max(1, int(size / _RATIO)), max(1, int(step / _RATIO))
        out = ["".join(words[i : i + w_size]).strip() for i in range(0, len(words), w_step)]
        # the last windows can be suffixes of the one before: drop them
        kept = [w for k, w in enumerate(out) if w and (k == 0 or not out[k - 1].endswith(w))]
        return kept or [text]

    def tail(self, text: str, n: int) -> str:
        """The last ``n`` tokens of ``text`` (the overlap carried into the next chunk)."""
        if n <= 0:
            return ""
        if self._enc is not None:
            ids = self._enc.encode(text, disallowed_special=())
            return str(self._enc.decode(ids[-n:])).strip()
        words = text.split()
        return " ".join(words[-max(1, int(n / _RATIO)) :])


@lru_cache
def get_tokenizer(kind: str = "words") -> Tokenizer:
    return Tokenizer(kind)
