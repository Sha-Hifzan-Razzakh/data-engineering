"""BM25 sparse encoder for the keyword side of retrieval (policy-intel ``rag_core.store.sparse``).

Division of labour (Qdrant's BM25 setup):

* here: tokenise and compute the term-frequency part ``tf*(k1+1) / (tf + k1*(1-b+b*dl/avgdl))``;
* Qdrant: applies IDF at query time (sparse vector with ``modifier=IDF``), so term rarity always
  reflects the live collection; no corpus statistics to maintain.

The tokenizer keeps identifiers intact and also emits their parts, so a question naming
``gold.fact_transaction``, ``e1_berka_daily``, ``ctl.run``, ``P1``, ``D01a`` or ``run 123``
matches the passage that names it exactly (what dense embeddings blur). Compound parts of a dotted
or slashed identifier are emitted too: ``airflow/config/dags/e1_berka_daily.yaml`` also yields
``e1_berka_daily``, ``gold.fact_transaction`` also ``fact_transaction``. Offline and deterministic;
any change here must bump ``SparseConfig.encoder`` because stored and query terms must come from
the same code.
"""

from __future__ import annotations

import hashlib
import re
from collections import Counter
from collections.abc import Callable

from de_assist.config import SparseConfig

SparseVector = tuple[list[int], list[float]]
SparseBatch = tuple[list[list[int]], list[list[float]]]

_TOKEN = re.compile(r"[a-z0-9]+(?:[.\-/_][a-z0-9]+)*")
_PART = re.compile(r"[a-z0-9]+")
_SEGMENT = re.compile(r"[./]")
STOPWORDS = frozenset(
    [
        "a",
        "about",
        "above",
        "after",
        "again",
        "against",
        "all",
        "am",
        "an",
        "and",
        "any",
        "are",
        "as",
        "at",
        "be",
        "because",
        "been",
        "before",
        "being",
        "below",
        "between",
        "both",
        "but",
        "by",
        "can",
        "could",
        "did",
        "do",
        "does",
        "doing",
        "down",
        "during",
        "each",
        "few",
        "for",
        "from",
        "further",
        "had",
        "has",
        "have",
        "having",
        "he",
        "her",
        "here",
        "hers",
        "him",
        "his",
        "how",
        "i",
        "if",
        "in",
        "into",
        "is",
        "it",
        "its",
        "itself",
        "just",
        "me",
        "more",
        "most",
        "my",
        "no",
        "nor",
        "not",
        "of",
        "off",
        "on",
        "once",
        "only",
        "or",
        "other",
        "our",
        "ours",
        "out",
        "over",
        "own",
        "same",
        "she",
        "should",
        "so",
        "some",
        "such",
        "than",
        "that",
        "the",
        "their",
        "theirs",
        "them",
        "then",
        "there",
        "these",
        "they",
        "this",
        "those",
        "through",
        "to",
        "too",
        "under",
        "until",
        "up",
        "very",
        "was",
        "we",
        "were",
        "what",
        "when",
        "where",
        "which",
        "while",
        "who",
        "whom",
        "why",
        "will",
        "with",
        "you",
        "your",
    ]
)


def _stem(token: str) -> str:
    """Tiny suffix stripper: enough to match loads/load, failed/fail, running/runn(ing)."""
    if token.isdigit() or len(token) <= 3:
        return token
    if token.endswith("ies") and len(token) > 4:
        return token[:-3] + "y"
    if token.endswith("sses"):
        return token[:-2]
    if token.endswith("ing") and len(token) > 5:
        return token[:-3]
    if token.endswith("ed") and len(token) > 4:
        return token[:-2]
    if token.endswith("s") and not token.endswith("ss") and len(token) > 3:
        return token[:-1]
    return token


def tokenize(text: str) -> list[str]:
    """Terms of ``text``: identifiers as written, their compound segments, then their stemmed
    parts (stopwords and single letters dropped from the parts, never from identifiers)."""
    out: list[str] = []
    for tok in _TOKEN.findall(text.lower()):
        parts = _PART.findall(tok)
        if len(parts) > 1:
            out.append(tok)  # the identifier as written: "gold.fact_transaction", "e1_berka_daily"
            segments = [s for s in _SEGMENT.split(tok) if s]
            if len(segments) > 1:
                # "fact_transaction" of "gold.fact_transaction"; "e1_berka_daily" of a path
                out.extend(s for s in segments if len(_PART.findall(s)) > 1)
        for p in parts:
            if p not in STOPWORDS and (len(p) > 1 or p.isdigit()):
                out.append(_stem(p))
    return out


def term_index(term: str) -> int:
    return (
        int.from_bytes(hashlib.blake2b(term.encode(), digest_size=4).digest(), "big") & 0x7FFFFFFF
    )


class BM25Encoder:
    def __init__(self, cfg: SparseConfig | None = None) -> None:
        c = cfg or SparseConfig()
        self.k1, self.b, self.avgdl = c.k1, c.b, float(c.avg_doc_tokens)

    @staticmethod
    def _pack(weights: dict[int, float]) -> SparseVector:
        items = sorted(weights.items())
        return [i for i, _ in items], [round(v, 6) for _, v in items]

    def encode_document(self, text: str) -> SparseVector:
        terms = tokenize(text)
        dl = len(terms) or 1
        norm = self.k1 * (1 - self.b + self.b * dl / self.avgdl)
        weights: dict[int, float] = {}
        for term, tf in Counter(terms).items():
            idx = term_index(term)
            weights[idx] = weights.get(idx, 0.0) + tf * (self.k1 + 1) / (tf + norm)
        return self._pack(weights)

    def encode_query(self, text: str) -> SparseVector:
        return self._pack({term_index(t): 1.0 for t in set(tokenize(text))})

    # LlamaIndex SparseEncoderCallable shape: list[str] -> (indices per text, values per text)
    def doc_fn(self) -> Callable[[list[str]], SparseBatch]:
        def encode(texts: list[str]) -> SparseBatch:
            pairs = [self.encode_document(t) for t in texts]
            return [p[0] for p in pairs], [p[1] for p in pairs]

        return encode

    def query_fn(self) -> Callable[[list[str]], SparseBatch]:
        def encode(texts: list[str]) -> SparseBatch:
            pairs = [self.encode_query(t) for t in texts]
            return [p[0] for p in pairs], [p[1] for p in pairs]

        return encode
