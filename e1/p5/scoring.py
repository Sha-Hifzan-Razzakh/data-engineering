"""Steps 3-4 of counterparty matching: score candidate pairs and band them.

- Deterministic: both sides share an LEI, FDIC CERT or registry id -> score 1.0.
- Otherwise ``total = 0.6 * Jaro-Winkler(name_std) + 0.3 * token_set_ratio + 0.1 * location``,
  each the best value across the two records' name variants (rapidfuzz, vectorised with
  ``process.cpdist``). Location is 1 for the same city, 0.5 for the same region, 0 otherwise.
  When either side has no city and no region, location is unknown and, with
  ``unknown_location: renormalise``, the name and token weights are rescaled to sum to 1.
- Bands: ``auto_match`` at or above ``thresholds.auto_match``, ``review`` at or above
  ``thresholds.review``, else ``no_match``. Reviewer decisions then override the band in the
  ``decide`` step (``e1.p5.review.apply_decisions``).

Scores are rounded to 4 decimals, so reruns on the same inputs give identical rows.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from decimal import ROUND_HALF_EVEN, Decimal

import psycopg
from psycopg import sql
from rapidfuzz import fuzz, process
from rapidfuzz.distance import JaroWinkler

from e1.p5.blocking import CandidatePair
from e1.p5.match_config import ScoringConfig, Thresholds
from e1.p5.standardise import NameRecord

_Q = Decimal("0.0001")


def q4(value: float) -> Decimal:
    """Round to 4 decimals (numeric(5,4)), half-even, from the float's shortest repr."""
    return Decimal(repr(float(value))).quantize(_Q, rounding=ROUND_HALF_EVEN)


@dataclass(frozen=True, order=True)
class PairScore:
    pair_id: str
    deterministic_key: str | None
    jaro_winkler_name: Decimal
    token_set_ratio: Decimal
    location_score: Decimal
    location_known: bool
    total_score: Decimal
    decision: str
    decision_source: str


def location_score(a: NameRecord, b: NameRecord) -> float | None:
    """1 same city, 0.5 same region, 0 different; None when either side has neither."""
    a_known = a.city is not None or a.region is not None
    b_known = b.city is not None or b.region is not None
    if not (a_known and b_known):
        return None
    if a.country and b.country and a.country != b.country:
        return 0.0
    if a.city and b.city and a.city == b.city:
        return 1.0
    if a.region and b.region and a.region == b.region:
        return 0.5
    return 0.0


def deterministic_key(
    a: Sequence[NameRecord], b: Sequence[NameRecord], keys: Iterable[str]
) -> str | None:
    """First identifier both entities share, e.g. ``lei:5493001KJTIIGC8Y1R12``."""
    for kind in keys:
        left = {getattr(r, kind) for r in a} - {None}
        right = {getattr(r, kind) for r in b} - {None}
        shared = sorted(str(v) for v in left & right)
        if shared:
            return f"{kind}:{shared[0]}"
    return None


def band(total: Decimal, thresholds: Thresholds) -> str:
    if total >= q4(thresholds.auto_match):
        return "auto_match"
    if total >= q4(thresholds.review):
        return "review"
    return "no_match"


def _best_location(a: Sequence[NameRecord], b: Sequence[NameRecord]) -> float | None:
    # Location fields are the same on every variant of an entity; variant 0 decides.
    return location_score(a[0], b[0])


def score_pairs(
    pairs: Sequence[CandidatePair],
    records: Iterable[NameRecord],
    scoring: ScoringConfig,
    thresholds: Thresholds,
) -> list[PairScore]:
    """Score every pair; returns one ``PairScore`` per pair, sorted by pair id."""
    by_entity: dict[str, list[NameRecord]] = defaultdict(list)
    for r in sorted(records):
        by_entity[r.entity].append(r)

    # Flatten every variant combination so rapidfuzz scores them in one vectorised call.
    owners: list[int] = []
    left_names: list[str] = []
    right_names: list[str] = []
    left_tokens: list[str] = []
    right_tokens: list[str] = []
    for i, p in enumerate(pairs):
        for ra in by_entity.get(p.left, []):
            for rb in by_entity.get(p.right, []):
                owners.append(i)
                left_names.append(ra.name_std)
                right_names.append(rb.name_std)
                left_tokens.append(" ".join(ra.name_tokens))
                right_tokens.append(" ".join(rb.name_tokens))

    jw_best = [0.0] * len(pairs)
    ts_best = [0.0] * len(pairs)
    if owners:
        jw = process.cpdist(
            left_names, right_names, scorer=JaroWinkler.normalized_similarity, workers=1
        )
        ts = process.cpdist(left_tokens, right_tokens, scorer=fuzz.token_set_ratio, workers=1)
        for k, owner in enumerate(owners):
            jw_best[owner] = max(jw_best[owner], float(jw[k]))
            ts_best[owner] = max(ts_best[owner], float(ts[k]) / 100.0)

    w = scoring.weights
    out: list[PairScore] = []
    for i, p in enumerate(pairs):
        a, b = by_entity.get(p.left, []), by_entity.get(p.right, [])
        if not a or not b:
            continue
        det = deterministic_key(a, b, scoring.deterministic)
        loc = _best_location(a, b)
        jw_v, ts_v = q4(jw_best[i]), q4(ts_best[i])
        loc_v = q4(loc if loc is not None else 0.0)
        if det is not None:
            total = Decimal("1.0000")
            decision, source = "auto_match", "deterministic"
        else:
            if loc is None and scoring.unknown_location == "renormalise":
                raw = (w.name * float(jw_v) + w.tokens * float(ts_v)) / (w.name + w.tokens)
            else:
                raw = w.name * float(jw_v) + w.tokens * float(ts_v) + w.location * float(loc_v)
            total = min(q4(raw), Decimal("1.0000"))
            decision, source = band(total, thresholds), "threshold"
        out.append(
            PairScore(
                pair_id=p.pair_id,
                deterministic_key=det,
                jaro_winkler_name=jw_v,
                token_set_ratio=ts_v,
                location_score=loc_v,
                location_known=loc is not None,
                total_score=total,
                decision=decision,
                decision_source=source,
            )
        )
    return sorted(out)


def write_scores(conn: psycopg.Connection, scores: Sequence[PairScore], run_id: int) -> int:
    """Insert this run's scores into ``silver.match_score``."""
    cols = (
        "run_id",
        "pair_id",
        "deterministic_key",
        "jaro_winkler_name",
        "token_set_ratio",
        "location_score",
        "location_known",
        "total_score",
        "decision",
        "decision_source",
    )
    with conn.transaction(), conn.cursor() as cur:
        cur.execute("DELETE FROM silver.match_score WHERE run_id = %s", (run_id,))
        copy_sql = sql.SQL("COPY silver.match_score ({}) FROM STDIN").format(
            sql.SQL(", ").join(sql.Identifier(c) for c in cols)
        )
        with cur.copy(copy_sql) as copy:
            for s in scores:
                copy.write_row(
                    (
                        run_id,
                        s.pair_id,
                        s.deterministic_key,
                        s.jaro_winkler_name,
                        s.token_set_ratio,
                        s.location_score,
                        s.location_known,
                        s.total_score,
                        s.decision,
                        s.decision_source,
                    )
                )
    return len(scores)
