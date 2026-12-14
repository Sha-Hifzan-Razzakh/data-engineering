"""Contract compatibility: breaking vs non-breaking changes and version bumps."""

from __future__ import annotations

import copy
from typing import Any

from e1.catalog.columns import table
from e1.contracts.compat import diff, is_widening, main, version_errors
from e1.contracts.generate import contract

BASE: dict[str, Any] = contract(table("gold.fact_transaction"))


def _head() -> dict[str, Any]:
    return copy.deepcopy(BASE)


def _props(doc: dict[str, Any]) -> list[dict[str, Any]]:
    props: list[dict[str, Any]] = doc["schema"][0]["properties"]
    return props


def _severities(head: dict[str, Any]) -> set[str]:
    return {c.severity for c in diff(BASE, head, "fact_transaction")}


def test_renaming_a_gold_column_is_breaking() -> None:
    head = _head()
    _props(head)[1]["name"] = "transaction_date_sk"
    changes = diff(BASE, head, "fact_transaction")
    assert any(c.severity == "breaking" and c.property == "date_sk" for c in changes)
    errors = version_errors(BASE, head, changes, "fact_transaction")
    assert errors and "major version bump" in errors[0]


def test_breaking_change_with_major_bump_passes() -> None:
    head = _head()
    _props(head).pop(1)
    head["version"] = f"{int(BASE['version'].split('.')[0]) + 1}.0.0"
    changes = diff(BASE, head, "fact_transaction")
    assert "breaking" in {c.severity for c in changes}
    assert version_errors(BASE, head, changes, "fact_transaction") == []


def test_adding_a_nullable_column_is_non_breaking() -> None:
    head = _head()
    _props(head).append(
        {"name": "channel", "logicalType": "string", "physicalType": "string", "required": False}
    )
    assert _severities(head) == {"non_breaking"}
    assert version_errors(BASE, head, diff(BASE, head, "fact_transaction"), "x") == []


def test_adding_a_required_column_is_breaking() -> None:
    head = _head()
    _props(head).append(
        {"name": "channel", "logicalType": "string", "physicalType": "string", "required": True}
    )
    assert "breaking" in _severities(head)


def test_making_a_column_required_is_breaking() -> None:
    head = _head()
    nullable = next(p for p in _props(head) if not p["required"])
    nullable["required"] = True
    assert "breaking" in _severities(head)


def test_type_narrowing_is_breaking_and_widening_is_not() -> None:
    narrowed = _head()
    amount = next(p for p in _props(narrowed) if p["name"] == "amount_aed")
    amount["physicalType"] = "decimal(10,2)"
    assert "breaking" in _severities(narrowed)

    widened = _head()
    amount = next(p for p in _props(widened) if p["name"] == "amount_aed")
    amount["physicalType"] = "decimal(16,2)"
    assert _severities(widened) == {"non_breaking"}


def test_widening_rules() -> None:
    assert is_widening("int", "bigint")
    assert not is_widening("bigint", "int")
    assert is_widening("decimal(12,2)", "decimal(14,4)")
    assert not is_widening("decimal(12,2)", "decimal(12,4)")
    assert is_widening("int", "decimal(12,2)")
    assert not is_widening("date", "string")


def test_primary_key_change_is_breaking() -> None:
    head = _head()
    _props(head)[0]["primaryKey"] = False
    _props(head)[1]["primaryKey"] = True
    assert "breaking" in _severities(head)


def test_description_change_is_non_breaking() -> None:
    head = _head()
    _props(head)[0]["description"] = "Changed wording."
    assert _severities(head) == {"non_breaking"}


def test_removed_contract_is_breaking_and_new_is_not() -> None:
    assert diff(BASE, None, "fact_transaction")[0].severity == "breaking"
    assert version_errors(BASE, None, [], "fact_transaction")
    assert diff(None, BASE, "fact_transaction")[0].severity == "non_breaking"


def test_version_going_down_fails() -> None:
    head = _head()
    head["version"] = "0.9.0"
    assert version_errors(BASE, head, [], "fact_transaction")


def test_cli_against_head_passes() -> None:
    assert main(["--base", "HEAD"]) == 0


def test_cli_unknown_base_fails() -> None:
    assert main(["--base", "refs/heads/does-not-exist"]) == 2
