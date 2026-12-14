"""ODCS contracts generated from the catalog."""

from __future__ import annotations

import yaml

from e1.catalog.columns import TABLES
from e1.contracts.generate import (
    ODCS_API_VERSION,
    contract,
    contract_path,
    gold_tables,
    logical_type,
    main,
    stale_files,
)
from e1.contracts.versions import CONTRACT_VERSIONS


def test_contracts_up_to_date() -> None:
    assert stale_files() == [], "run: python -m e1.contracts.generate"
    assert main(["--check"]) == 0


def test_every_gold_table_has_a_contract_and_version() -> None:
    gold = gold_tables()
    assert gold, "catalog has no gold tables"
    for t in gold:
        assert contract_path(t).exists(), t.fqn
        assert t.name in CONTRACT_VERSIONS, t.fqn
    assert set(CONTRACT_VERSIONS) == {t.name for t in gold}


def test_contract_matches_catalog_columns_and_keys() -> None:
    for t in gold_tables():
        doc = yaml.safe_load(contract_path(t).read_text())
        assert doc["apiVersion"] == ODCS_API_VERSION
        assert doc["kind"] == "DataContract"
        assert doc["version"] == CONTRACT_VERSIONS[t.name]
        props = doc["schema"][0]["properties"]
        assert [p["name"] for p in props] == [c.name for c in t.columns]
        keys = [
            p["name"]
            for p in sorted(props, key=lambda p: p.get("primaryKeyPosition", 0))
            if p.get("primaryKey")
        ]
        assert tuple(keys) == t.primary_key
        for p, c in zip(props, t.columns, strict=True):
            assert p["required"] is (not c.nullable)
            assert p["classification"] == c.classification


def test_masked_columns_carry_mask_tags() -> None:
    for t in gold_tables():
        props = {p["name"]: p for p in contract(t)["schema"][0]["properties"]}
        for c in t.columns:
            if c.mask:
                assert f"mask:{c.mask}" in props[c.name]["tags"], f"{t.fqn}.{c.name}"


def test_logical_types_cover_every_catalog_type() -> None:
    for t in TABLES:
        for c in t.columns:
            assert logical_type(c) in {
                "integer",
                "number",
                "string",
                "date",
                "timestamp",
                "boolean",
            }
