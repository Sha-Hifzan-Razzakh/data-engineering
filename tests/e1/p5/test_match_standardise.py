"""Name standardisation (step 1): suffixes, ampersands, stop words, locations, variants."""

from __future__ import annotations

import pytest

from e1.p5.standardise import build_records, normalise_region, website_domain
from tests.e1.p5.match_fixtures import std


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("Wells Fargo Bank, National Association", "WELLS FARGO BANK"),
        ("Bank of America, N.A.", "BANK OF AMERICA"),
        ("JPMorgan Chase & Co.", "JPMORGAN CHASE"),
        ("WELLS FARGO & COMPANY", "WELLS FARGO"),
        ("Synchrony Financial Inc", "SYNCHRONY FINANCIAL"),
        ("ABC Real Estate L.L.C.", "ABC REAL ESTATE"),
        ("EMAAR PROPERTIES PJSC", "EMAAR PROPERTIES"),
        ("Damac Real Estate Development FZE", "DAMAC REAL ESTATE DEVELOPMENT"),
        ("Acme Holdings Corp. Inc.", "ACME HOLDINGS"),  # suffixes stack
        ("  Ally   Bank  ", "ALLY BANK"),
    ],
)
def test_suffixes_are_dropped_from_the_end(raw: str, expected: str) -> None:
    assert std().name_std(raw) == expected


def test_ampersand_becomes_and_inside_a_name() -> None:
    assert std().name_std("Johnson & Johnson Bank") == "JOHNSON AND JOHNSON BANK"


def test_a_name_that_is_only_a_suffix_is_kept() -> None:
    assert std().name_std("Co") == "CO"
    assert std().name_std("Inc.") == "INC"


def test_stop_words_leave_tokens_but_not_name_std() -> None:
    s = std()
    name = s.name_std("The Bank of New York Mellon")
    assert name == "THE BANK OF NEW YORK MELLON"
    assert s.tokens(name) == ("BANK", "NEW", "YORK", "MELLON")
    assert s.tokens("THE") == ("THE",)  # never empties


def test_unicode_and_punctuation() -> None:
    assert std().name_std("Société Générale, S.A.") == "SOCIÉTÉ GÉNÉRALE SA"
    assert std().name_std("O'Neil-Smith Bank") == "ONEIL SMITH BANK"


def test_region_and_website_normalised() -> None:
    assert normalise_region("US-SD") == "SD"
    assert normalise_region("ae-du") == "DU"
    assert normalise_region("  ") is None
    assert website_domain("https://www.WellsFargo.com/about?x=1") == "wellsfargo.com"
    assert website_domain("wellsfargo.com:443") == "wellsfargo.com"
    assert website_domain("") is None


def test_variants_dedupe_on_standardised_name_and_skip_blanks() -> None:
    rows = [
        {
            "source_key": "L1",
            "name": "Acme Bank, N.A.",
            "other_names": ["ACME BANK", "Acme Banking Group", "", None],
            "country": "us",
        },
        {"source_key": "", "name": "No key"},
        {"source_key": "L2", "name": "  "},
    ]
    recs = build_records(rows, "gleif", std())
    assert [(r.source_key, r.variant_no, r.name_std) for r in recs] == [
        ("L1", 0, "ACME BANK"),
        ("L1", 1, "ACME BANKING GROUP"),
    ]
    assert recs[0].country == "US"
    assert recs[0].block_key == "ACME|US"
    assert recs[0].entity == "gleif:L1"


def test_standardisation_is_deterministic() -> None:
    s = std()
    names = ["Wells Fargo & Co", "Bank of America, N.A.", "The Bank of New York Mellon"]
    assert [s.name_std(n) for n in names] == [std().name_std(n) for n in names]
