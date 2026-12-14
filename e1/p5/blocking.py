"""Step 2 of counterparty matching: candidate pairs inside blocks, under a hard pair budget.

Blocking rules (``blocking.rules`` in the config):

- ``first_token_country``: records sharing the first standardised token and the country. A
  block that would produce more than ``split_block_over`` pairs is split on the second token.
- ``shared_identifier``: records sharing an LEI, FDIC CERT or registry id.
- ``website_domain``: records sharing a website domain.

Pairs join two different sources (``dld_developer`` may also pair with itself). A pair found
by several rules keeps the strongest rule. More than ``pair_budget`` pairs stops the run.
"""

from __future__ import annotations

import hashlib
from collections import defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from itertools import combinations

import psycopg
from psycopg import sql

from de_core.errors import DeCoreError
from e1.p5.match_config import BlockingConfig
from e1.p5.standardise import NameRecord

RULE_PRIORITY = {"shared_identifier": 0, "website_domain": 1, "first_token_country": 2}


@dataclass(frozen=True, order=True)
class CandidatePair:
    pair_id: str
    left: str  # "source:source_key", the lower of the sorted pair
    right: str
    block_key: str
    blocking_rule: str

    @property
    def left_source(self) -> str:
        return self.left.split(":", 1)[0]

    @property
    def left_key(self) -> str:
        return self.left.split(":", 1)[1]

    @property
    def right_source(self) -> str:
        return self.right.split(":", 1)[0]

    @property
    def right_key(self) -> str:
        return self.right.split(":", 1)[1]


@dataclass
class BlockingMetrics:
    entities: int = 0
    blocks: int = 0
    blocks_split: int = 0
    largest_block_pairs: int = 0
    pairs_by_rule: dict[str, int] = field(default_factory=dict)
    pairs: int = 0
    budget: int = 0

    def as_dict(self) -> dict[str, object]:
        return {
            "entities": self.entities,
            "blocks": self.blocks,
            "blocks_split": self.blocks_split,
            "largest_block_pairs": self.largest_block_pairs,
            "pairs_by_rule": dict(sorted(self.pairs_by_rule.items())),
            "pairs": self.pairs,
            "budget": self.budget,
        }


class PairBudgetExceeded(DeCoreError):
    """Blocking produced more candidate pairs than the budget allows."""

    def __init__(self, metrics: BlockingMetrics) -> None:
        self.metrics = metrics
        super().__init__(
            f"blocking produced {metrics.pairs} candidate pairs, over the budget of "
            f"{metrics.budget}; largest block {metrics.largest_block_pairs} pairs. "
            "Tighten blocking (lower split_block_over) or raise blocking.pair_budget."
        )


def pair_id(a: str, b: str) -> str:
    """SHA-256 of the two ``source:source_key`` values in sorted order."""
    left, right = sorted((a, b))
    return hashlib.sha256(f"{left}\n{right}".encode()).hexdigest()


def _allowed(a: str, b: str, same_source_allowed: frozenset[str]) -> bool:
    if a == b:
        return False
    sa, sb = a.split(":", 1)[0], b.split(":", 1)[0]
    return sa != sb or sa in same_source_allowed


def _count_pairs(members: Sequence[str], same_source_allowed: frozenset[str]) -> int:
    """Allowed pairs in a block without enumerating them: all pairs minus same-source ones."""
    per_source: dict[str, int] = defaultdict(int)
    for m in members:
        per_source[m.split(":", 1)[0]] += 1
    n = len(members)
    same = sum(c * (c - 1) // 2 for s, c in per_source.items() if s not in same_source_allowed)
    return n * (n - 1) // 2 - same


def generate_pairs(
    records: Iterable[NameRecord], cfg: BlockingConfig
) -> tuple[list[CandidatePair], BlockingMetrics]:
    """All candidate pairs, sorted by pair id. Raises ``PairBudgetExceeded`` over budget."""
    recs = sorted(records)
    same = frozenset(cfg.same_source_allowed)
    metrics = BlockingMetrics(entities=len({r.entity for r in recs}), budget=cfg.pair_budget)
    groups: dict[tuple[str, str], set[str]] = defaultdict(set)

    if "first_token_country" in cfg.rules:
        first: dict[str, set[str]] = defaultdict(set)
        second: dict[str, dict[str, set[str]]] = defaultdict(lambda: defaultdict(set))
        for r in recs:
            if not r.first_token:
                continue
            first[r.block_key].add(r.entity)
            second[r.block_key][r.second_token].add(r.entity)
        for key in sorted(first):
            members = sorted(first[key])
            if _count_pairs(members, same) > cfg.split_block_over:
                metrics.blocks_split += 1
                for token in sorted(second[key]):
                    tok, _, country = key.partition("|")
                    groups[("first_token_country", f"{tok} {token}|{country}")] |= second[key][
                        token
                    ]
            else:
                groups[("first_token_country", key)] |= first[key]

    if "shared_identifier" in cfg.rules:
        for r in recs:
            for kind, value in (
                ("lei", r.lei),
                ("fdic_cert", r.fdic_cert),
                ("registry_id", r.registry_id),
            ):
                if value is not None:
                    groups[("shared_identifier", f"{kind}:{value}")].add(r.entity)

    if "website_domain" in cfg.rules:
        for r in recs:
            if r.website_domain:
                groups[("website_domain", f"web:{r.website_domain}")].add(r.entity)

    best: dict[str, CandidatePair] = {}
    for (rule, key), member_set in sorted(groups.items()):
        members = sorted(member_set)
        if len(members) < 2:
            continue
        metrics.blocks += 1
        block_pairs = 0
        for a, b in combinations(members, 2):
            if not _allowed(a, b, same):
                continue
            block_pairs += 1
            pid = pair_id(a, b)
            left, right = sorted((a, b))
            candidate = CandidatePair(pid, left, right, key, rule)
            current = best.get(pid)
            if current is None or (RULE_PRIORITY[rule], key) < (
                RULE_PRIORITY[current.blocking_rule],
                current.block_key,
            ):
                best[pid] = candidate
            if len(best) > cfg.pair_budget:
                metrics.largest_block_pairs = max(metrics.largest_block_pairs, block_pairs)
                metrics.pairs = len(best)
                raise PairBudgetExceeded(metrics)
        metrics.largest_block_pairs = max(metrics.largest_block_pairs, block_pairs)

    pairs = sorted(best.values())
    metrics.pairs = len(pairs)
    for p in pairs:
        metrics.pairs_by_rule[p.blocking_rule] = metrics.pairs_by_rule.get(p.blocking_rule, 0) + 1
    return pairs, metrics


def write_pairs(conn: psycopg.Connection, pairs: Sequence[CandidatePair], run_id: int) -> int:
    """Insert this run's pairs into ``silver.match_candidate_pair``."""
    cols = (
        "run_id",
        "pair_id",
        "left_source",
        "left_key",
        "right_source",
        "right_key",
        "block_key",
        "blocking_rule",
    )
    with conn.transaction(), conn.cursor() as cur:
        cur.execute("DELETE FROM silver.match_candidate_pair WHERE run_id = %s", (run_id,))
        copy_sql = sql.SQL("COPY silver.match_candidate_pair ({}) FROM STDIN").format(
            sql.SQL(", ").join(sql.Identifier(c) for c in cols)
        )
        with cur.copy(copy_sql) as copy:
            for p in pairs:
                copy.write_row(
                    (
                        run_id,
                        p.pair_id,
                        p.left_source,
                        p.left_key,
                        p.right_source,
                        p.right_key,
                        p.block_key,
                        p.blocking_rule,
                    )
                )
    return len(pairs)
