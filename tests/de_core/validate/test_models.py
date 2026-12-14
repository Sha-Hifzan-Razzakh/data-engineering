"""quality.yaml models: the P1 profile loads, bad profiles fail with the field named."""

from __future__ import annotations

import pytest

from de_core.errors import ConfigError
from de_core.validate import parse_profile
from tests.de_core.validate.helpers import PROFILE


def test_p1_profile_has_every_spec_rule() -> None:
    ids = {r.id for r in PROFILE.rules}
    assert {"T01", "T02", "T03", "T04", "T05", "T06", "T07", "D01a", "D01b", "C01", "R01"} <= ids
    assert PROFILE.pipeline == "e1_p1_core_banking"


def test_actions_match_the_spec() -> None:
    by_id = {r.id: r for r in PROFILE.rules}
    assert by_id["T01"].action == "fix"
    assert by_id["T02"].action == by_id["T03"].action == by_id["T05"].action == "quarantine"
    assert by_id["T04"].action == by_id["T06"].action == "warn"
    assert by_id["T07"].action == "fix"
    assert by_id["D01a"].action == by_id["D01b"].action == "fix"
    assert by_id["D01a"].flag_column == "unemp_rate_95_missing"
    assert by_id["C01"].action == "quarantine"
    assert (by_id["R01"].kind, by_id["R01"].metric, by_id["R01"].max) == (
        "statistical",
        "quarantine_share",
        0.01,
    )


def test_missing_field_is_named() -> None:
    bad = "version: 1\npipeline: p\nrules:\n  - {id: X1, entity: t, kind: range, column: a}\n"
    with pytest.raises(ConfigError, match=r"rules\.0.*range rule X1 needs min or max"):
        parse_profile(bad)


def test_unknown_field_is_rejected() -> None:
    bad = (
        "version: 1\npipeline: p\nrules:\n"
        "  - {id: X1, entity: t, kind: 'null', column: a, colour: red}\n"
    )
    with pytest.raises(ConfigError, match="colour"):
        parse_profile(bad)


def test_fix_needs_set_and_statistical_cannot_quarantine() -> None:
    with pytest.raises(ConfigError, match="needs set"):
        parse_profile(
            "version: 1\npipeline: p\nrules:\n"
            "  - {id: X1, entity: t, kind: cross_column, check: 'a > 0', action: fix}\n"
        )
    with pytest.raises(ConfigError, match="warn or fail"):
        parse_profile(
            "version: 1\npipeline: p\nrules:\n  - {id: X1, entity: t, kind: statistical,"
            " metric: row_count, min: 1, action: quarantine}\n"
        )


def test_duplicate_rule_ids_are_rejected() -> None:
    rule = "  - {id: X1, entity: t, kind: 'null', column: a}\n"
    with pytest.raises(ConfigError, match="duplicate rule ids: X1"):
        parse_profile("version: 1\npipeline: p\nrules:\n" + rule + rule)


def test_star_expands_to_every_entity() -> None:
    r01 = next(r for r in PROFILE.rules if r.id == "R01")
    assert r01.entities(["a", "b"]) == ["a", "b"]
    with pytest.raises(ConfigError, match="unknown entities"):
        next(r for r in PROFILE.rules if r.id == "T02").entities(["account"])
