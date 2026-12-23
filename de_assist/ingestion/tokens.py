"""Token counting and splitting: tiktoken (cl100k_base), or a word estimate.

tiktoken downloads its encoding file on first use. The offline profile asks for ``words`` so tests
never touch the network; ``tiktoken`` falls back to the estimate (with a warning) when the file
cannot be fetched. ``Tokenizer.name`` says which one is in use, and the index fingerprint includes
it, because the two chunk differently.

:func:`cl100k_encoding` is the one loader of the encoding for the whole process (chunking here,
usage estimates in ``de_assist.answer.usage``): it tries once and remembers the outcome, success
or failure, so a host without network access pays for one refused download, not one per call
(known issue A8). ``ASSIST_TOKENIZER=words`` skips tiktoken entirely: every count and split is
the word estimate, and the index fingerprint says so.
"""

from __future__ import annotations

import logging
import os
import re
import threading
from functools import lru_cache
from typing import Any

log = logging.getLogger(__name__)
_WORD = re.compile(r"\S+\s*")
_RATIO = 1.33  # tokens per whitespace word, roughly, for English prose and code

TOKENIZER_ENV = "ASSIST_TOKENIZER"
ENCODING = "cl100k_base"

_lock = threading.Lock()
_loaded = False
_encoding: Any = None


def tiktoken_disabled() -> bool:
    """``ASSIST_TOKENIZER=words``: never load tiktoken (air-gapped hosts, reproducible counts)."""
    return os.environ.get(TOKENIZER_ENV, "").strip().lower() == "words"


def _load_encoding() -> Any:
    import tiktoken

    return tiktoken.get_encoding(ENCODING)


def cl100k_encoding() -> Any:
    """tiktoken's ``cl100k_base`` encoding, or None when it cannot be loaded or is turned off.

    The first call tries to load it (tiktoken may download the file); every later call in the
    process returns what that attempt gave, so a failure is never retried.
    """
    global _loaded, _encoding
    if tiktoken_disabled():
        return None
    if _loaded:
        return _encoding
    with _lock:
        if not _loaded:
            try:
                _encoding = _load_encoding()
            except Exception as exc:  # not installed, or the encoding download was refused
                _encoding = None
                log.warning(
                    "tiktoken unavailable (%s: %s): estimating tokens from words for the rest"
                    " of this process; set %s=words to skip it",
                    type(exc).__name__,
                    str(exc).strip().splitlines()[0] if str(exc).strip() else "",
                    TOKENIZER_ENV,
                )
            _loaded = True
    return _encoding


def reset_encoding_cache() -> None:
    """Forget the outcome of the load (tests)."""
    global _loaded, _encoding
    with _lock:
        _loaded, _encoding = False, None
    _tokenizer.cache_clear()


class Tokenizer:
    def __init__(self, kind: str = "words") -> None:
        self._enc: Any = cl100k_encoding() if kind == "tiktoken" else None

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


def get_tokenizer(kind: str = "words") -> Tokenizer:
    """The tokenizer of ``kind``; ``ASSIST_TOKENIZER=words`` turns ``tiktoken`` into words."""
    return _tokenizer("words" if tiktoken_disabled() else kind)


@lru_cache
def _tokenizer(kind: str) -> Tokenizer:
    return Tokenizer(kind)
