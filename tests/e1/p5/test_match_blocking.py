"""Blocking (step 2): cross-source pairs inside blocks, rule priority, splitting, budget."""

from __future__ import annotations

import pytest

from e1.p5.blocking import PairBudgetExceeded, generate_pairs, pair_id
from e1.p5.match_config import BlockingConfig
from tests.e1.p5.match_fixtures import config, records, wells_fargo


def test_pair_id_is_symmetric_sha256() -> None:
    assert pair_id("fdic:1", "cfpb:X") == pair_id("cfpb:X", "fdic:1")
    assert len(pair_id("a:1", "b:2")) == 64


def test_known_bank_pairs_across_sources_only() -> None:
    recs = wells_fargo() + records(
        "fdic", {"source_key": "9999", "name": "Wells Bank", "country": "US", "fdic_cert": 9999}
    )
    pairs, metrics = generate_pairs(recs, config().blocking)
    found = {(p.left, p.right) for p in pairs}
    assert ("cfpb:WELLS FARGO & COMPANY", "fdic:3511") in found
    assert ("fdic:3511", "gleif:KB1H1DSPRFMYMCUFXT09") in found
    # the two FDIC records share the WELLS|US block but are the same source
    assert ("fdic:3511", "fdic:9999") not in found
    assert metrics.pairs == len(pairs)
    assert pairs == sorted(pairs)


def test_dld_developers_may_pair_with_each_other() -> None:
    recs = records(
        "dld_developer",
        {"source_key": "1", "name": "Emaar Properties PJSC", "country": "AE"},
        {"source_key": "2", "name": "EMAAR PROPERTIES", "country": "AE"},
    ) + records(
        "dld_office", {"source_key": "EMAAR OFFICE", "name": "Emaar Office", "country": "AE"}
    )
    pairs, _ = generate_pairs(recs, config().blocking)
    found = {(p.left, p.right) for p in pairs}
    assert ("dld_developer:1", "dld_developer:2") in found
    assert len(found) == 3


def test_shared_identifier_wins_over_name_block() -> None:
    a = records(
        "gleif", {"source_key": "L1", "name": "Alpha Bank", "country": "US", "lei": "L" * 20}
    )
    b = records(
        "dld_developer",
        {"source_key": "7", "name": "Alpha Developers", "country": "US", "lei": "L" * 20},
    )
    pairs, metrics = generate_pairs(a + b, config().blocking)
    assert len(pairs) == 1
    assert pairs[0].blocking_rule == "shared_identifier"
    assert pairs[0].block_key == f"lei:{'L' * 20}"
    assert metrics.pairs_by_rule == {"shared_identifier": 1}


def test_different_countries_do_not_block_together() -> None:
    a = records("fdic", {"source_key": "1", "name": "Mashreq Bank", "country": "US"})
    b = records("dld_developer", {"source_key": "2", "name": "Mashreq Bank", "country": "AE"})
    pairs, _ = generate_pairs(a + b, config().blocking)
    assert pairs == []


def _big_block(n: int) -> list:
    left = records(
        "fdic",
        *(
            {"source_key": str(i), "name": f"First {'AB'[i % 2]} Bank {i}", "country": "US"}
            for i in range(n)
        ),
    )
    right = records(
        "gleif",
        *(
            {"source_key": f"G{i}", "name": f"First {'AB'[i % 2]} Trust {i}", "country": "US"}
            for i in range(n)
        ),
    )
    return left + right


def test_large_block_splits_on_second_token() -> None:
    cfg = BlockingConfig(rules=("first_token_country",), pair_budget=10_000, split_block_over=50)
    pairs, metrics = generate_pairs(_big_block(20), cfg)  # 20*20 = 400 pairs > 50, so split
    assert metrics.blocks_split == 1
    assert {p.block_key for p in pairs} == {"FIRST A|US", "FIRST B|US"}
    assert len(pairs) == 2 * 10 * 10


def test_budget_stops_blocking_with_metrics() -> None:
    cfg = BlockingConfig(rules=("first_token_country",), pair_budget=150, split_block_over=10_000)
    with pytest.raises(PairBudgetExceeded) as exc:
        generate_pairs(_big_block(20), cfg)
    m = exc.value.metrics
    assert m.pairs == 151
    assert m.budget == 150
    assert "over the budget of 150" in str(exc.value)


def test_under_budget_uses_the_spec_default() -> None:
    cfg = config().blocking
    assert cfg.pair_budget == 200_000
    pairs, metrics = generate_pairs(_big_block(30), cfg)
    assert metrics.pairs == len(pairs) <= cfg.pair_budget


def test_blocking_is_deterministic() -> None:
    recs = wells_fargo() + _big_block(5)
    assert (
        generate_pairs(recs, config().blocking)[0]
        == generate_pairs(list(reversed(recs)), config().blocking)[0]
    )
