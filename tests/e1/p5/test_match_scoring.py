"""Scoring (steps 3-4): known pairs auto-match, unrelated names don't, identifiers win."""

from __future__ import annotations

from decimal import Decimal

import pytest

pytest.importorskip("rapidfuzz")

from e1.p5.blocking import CandidatePair, generate_pairs, pair_id
from e1.p5.match_config import ScoringConfig
from e1.p5.scoring import band, location_score, q4, score_pairs
from e1.p5.standardise import NameRecord
from tests.e1.p5.match_fixtures import WELLS_LEI, config, records, wells_fargo


def _pair(a: NameRecord, b: NameRecord, rule: str = "first_token_country") -> CandidatePair:
    left, right = sorted((a.entity, b.entity))
    return CandidatePair(pair_id(left, right), left, right, "test", rule)


def _score(a: list[NameRecord], b: list[NameRecord], scoring: ScoringConfig | None = None):
    cfg = config()
    (s,) = score_pairs([_pair(a[0], b[0])], a + b, scoring or cfg.scoring, cfg.thresholds)
    return s


def test_known_bank_pairs_auto_match() -> None:
    recs = wells_fargo()
    cfg = config()
    pairs, _ = generate_pairs(recs, cfg.blocking)
    scores = {s.pair_id: s for s in score_pairs(pairs, recs, cfg.scoring, cfg.thresholds)}
    fdic_gleif = scores[pair_id("fdic:3511", f"gleif:{WELLS_LEI}")]
    fdic_cfpb = scores[pair_id("fdic:3511", "cfpb:WELLS FARGO & COMPANY")]
    cfpb_gleif = scores[pair_id("cfpb:WELLS FARGO & COMPANY", f"gleif:{WELLS_LEI}")]
    for s in (fdic_gleif, fdic_cfpb, cfpb_gleif):
        assert s.total_score > Decimal("0.92"), s
        assert s.decision == "auto_match"
        assert s.decision_source == "threshold"
    assert fdic_gleif.location_score == Decimal("1.0000") and fdic_gleif.location_known
    assert not fdic_cfpb.location_known  # CFPB has no company location: weights renormalised


@pytest.mark.parametrize(
    ("left", "right"),
    [
        ("Citibank, N.A.", "Capital One, N.A."),
        ("Emirates NBD Bank PJSC", "Mashreq Bank PSC"),
        ("Discover Bank", "Synchrony Bank"),
    ],
)
def test_unrelated_names_score_below_review(left: str, right: str) -> None:
    a = records(
        "fdic",
        {"source_key": "1", "name": left, "country": "US", "region": "NY", "city": "New York"},
    )
    b = records(
        "gleif",
        {"source_key": "2", "name": right, "country": "US", "region": "VA", "city": "McLean"},
    )
    s = _score(a, b)
    assert s.total_score < Decimal("0.80"), s
    assert s.decision == "no_match"


def test_deterministic_lei_match_wins_over_weak_names() -> None:
    a = records(
        "gleif", {"source_key": "G", "name": "Alpha Holdings", "country": "US", "lei": WELLS_LEI}
    )
    b = records(
        "dld_developer",
        {"source_key": "7", "name": "Omega Developers", "country": "AE", "lei": WELLS_LEI},
    )
    s = _score(a, b)
    assert s.deterministic_key == f"lei:{WELLS_LEI}"
    assert s.total_score == Decimal("1.0000")
    assert (s.decision, s.decision_source) == ("auto_match", "deterministic")
    assert s.jaro_winkler_name < Decimal("0.80")  # the name features are still recorded


def test_review_band_for_near_misses() -> None:
    a = records(
        "fdic",
        {
            "source_key": "1",
            "name": "First National Bank of Omaha",
            "country": "US",
            "region": "NE",
            "city": "Omaha",
        },
    )
    b = records(
        "gleif",
        {
            "source_key": "2",
            "name": "First National Bank of Pennsylvania",
            "country": "US",
            "region": "PA",
            "city": "Hermitage",
        },
    )
    s = _score(a, b)
    assert Decimal("0.70") < s.total_score < Decimal("0.92")


def test_best_score_across_name_variants() -> None:
    a = records(
        "fdic", {"source_key": "1", "name": "Acme Bank, N.A.", "country": "US", "region": "NY"}
    )
    b = records(
        "gleif",
        {
            "source_key": "G",
            "name": "ZZZ Holdco",
            "other_names": ["Acme Bank, National Association"],
            "country": "US",
            "region": "US-NY",
        },
    )
    s = _score(a, b)
    assert s.jaro_winkler_name == Decimal("1.0000")
    assert s.location_score == Decimal("0.5000")


def test_location_rules() -> None:
    def rec(**kw: object) -> NameRecord:
        return records("fdic", {"source_key": "1", "name": "X Bank", **kw})[0]

    assert (
        location_score(rec(country="US", city="A", region="R"), rec(country="US", city="A")) == 1.0
    )
    assert (
        location_score(
            rec(country="US", city="A", region="R"), rec(country="US", city="B", region="R")
        )
        == 0.5
    )
    assert location_score(rec(country="US", city="A"), rec(country="US", city="B")) == 0.0
    assert location_score(rec(country="US", city="A"), rec(country="AE", city="A")) == 0.0
    assert location_score(rec(country="US"), rec(country="US", city="A")) is None


def test_zero_location_mode_caps_unknown_location_pairs() -> None:
    a = records(
        "fdic",
        {"source_key": "1", "name": "Wells Fargo Bank", "country": "US", "city": "Sioux Falls"},
    )
    b = records("cfpb", {"source_key": "W", "name": "Wells Fargo Bank", "country": "US"})
    renorm = _score(a, b)
    zero = _score(a, b, ScoringConfig(unknown_location="zero"))
    assert renorm.total_score == Decimal("1.0000")
    assert zero.total_score == Decimal("0.9000")  # why the spec's 0-for-unknown was changed
    assert zero.decision == "review"


def test_bands_and_rounding() -> None:
    t = config().thresholds
    assert band(Decimal("0.9200"), t) == "auto_match"
    assert band(Decimal("0.9199"), t) == "review"
    assert band(Decimal("0.8000"), t) == "review"
    assert band(Decimal("0.7999"), t) == "no_match"
    assert q4(0.123456) == Decimal("0.1235")


def test_reruns_produce_identical_scores() -> None:
    recs = wells_fargo() + records(
        "fdic",
        {"source_key": "7213", "name": "Wells Bank & Trust Co", "country": "US", "region": "IA"},
    )
    cfg = config()
    first = score_pairs(generate_pairs(recs, cfg.blocking)[0], recs, cfg.scoring, cfg.thresholds)
    again = score_pairs(
        generate_pairs(list(reversed(recs)), cfg.blocking)[0],
        list(reversed(recs)),
        cfg.scoring,
        cfg.thresholds,
    )
    assert first == again
