"""Shared fixtures for counterparty matching tests: one bank under three registries."""

from __future__ import annotations

from typing import Any

from e1.p5.match_config import MatchConfig, load_match_config
from e1.p5.standardise import NameRecord, Standardiser, build_records

WELLS_LEI = "KB1H1DSPRFMYMCUFXT09"


def config() -> MatchConfig:
    return load_match_config()


def std() -> Standardiser:
    return Standardiser.from_config(config().standardise)


def records(source: str, *rows: dict[str, Any]) -> list[NameRecord]:
    return build_records(rows, source, std())


def wells_fargo() -> list[NameRecord]:
    """FDIC legal name, CFPB trade name and GLEIF legal name of the same bank."""
    return (
        records(
            "fdic",
            {
                "source_key": "3511",
                "name": "Wells Fargo Bank, National Association",
                "country": "US",
                "region": "SD",
                "city": "Sioux Falls",
                "fdic_cert": 3511,
                "website": "https://www.wellsfargo.com/",
            },
        )
        + records(
            "cfpb",
            {
                "source_key": "WELLS FARGO & COMPANY",
                "name": "WELLS FARGO & COMPANY",
                "country": "US",
            },
        )
        + records(
            "gleif",
            {
                "source_key": WELLS_LEI,
                "name": "WELLS FARGO BANK, NATIONAL ASSOCIATION",
                "other_names": ["Wells Fargo Bank, N.A."],
                "country": "US",
                "region": "US-SD",
                "city": "SIOUX FALLS",
                "lei": WELLS_LEI,
            },
        )
    )
