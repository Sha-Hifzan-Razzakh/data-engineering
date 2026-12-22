"""Governance SQL generated from the catalog (controls G01, row security, freshness)."""

from __future__ import annotations

import re

import pytest

from e1.catalog.columns import TABLES, table
from e1.catalog.model import Column, Table
from e1.governance.policy import (
    BERKA_REGIONS,
    FUNCTIONS,
    FUNCTIONS_BY_NAME,
    GOV_TABLES,
    check_catalog,
    governance_sql,
    is_stale,
    main,
    region_group,
    render,
    statements,
)

SQL = governance_sql()


def test_g01_every_pii_column_has_a_mask_in_generated_sql() -> None:
    for t in TABLES:
        for c in t.columns:
            if c.classification == "pii":
                assert c.mask, f"{t.fqn}.{c.name}"
                stmt = (
                    f"ALTER TABLE {{{{catalog}}}}.{t.fqn} ALTER COLUMN {c.name} "
                    f"SET MASK {{{{catalog}}}}.gov.{c.mask};"
                )
                assert stmt in SQL, stmt


def test_every_mask_named_in_catalog_has_a_function() -> None:
    masks = {c.mask for t in TABLES for c in t.columns if c.mask}
    for m in masks:
        assert f"CREATE OR REPLACE FUNCTION {{{{catalog}}}}.gov.{m}(" in SQL


def test_row_filter_on_every_gold_table_keyed_by_district_or_account() -> None:
    keyed = [
        t
        for t in TABLES
        if t.schema == "gold" and {c.name for c in t.columns} & {"district_sk", "account_sk"}
    ]
    assert table("gold.fact_transaction") in keyed
    for t in keyed:
        assert t.row_filter, t.fqn
        stmt = (
            f"ALTER TABLE {{{{catalog}}}}.{t.fqn} SET ROW FILTER "
            f"{{{{catalog}}}}.gov.{t.row_filter} ON ({t.row_filter_column});"
        )
        assert stmt in SQL, stmt


def test_facts_are_filtered_not_only_the_dimension() -> None:
    assert "gold.fact_transaction SET ROW FILTER {{catalog}}.gov.district_filter" in SQL
    assert "gold.fact_loan SET ROW FILTER {{catalog}}.gov.account_filter" in SQL


def test_function_signatures_match_spec() -> None:
    expected = {
        "mask_birth_date": ("DATE", "DATE"),
        "mask_string_null": ("STRING", "STRING"),
        "mask_id_bigint": ("BIGINT", "BIGINT"),
        "mask_id_string": ("STRING", "STRING"),
        "mask_name_initials": ("STRING", "STRING"),
        "mask_contact": ("STRING", "STRING"),
        "district_filter": ("INT", "BOOLEAN"),
        "account_filter": ("BIGINT", "BOOLEAN"),
        "region_filter": ("STRING", "BOOLEAN"),
    }
    assert set(FUNCTIONS_BY_NAME) == set(expected)
    for name, (param, ret) in expected.items():
        fn = FUNCTIONS_BY_NAME[name]
        assert (fn.param_type, fn.returns) == (param, ret)
        if fn.kind == "mask":
            assert fn.param_type == fn.returns, "a mask must return its input type"


def test_every_function_lets_data_engineers_see_stored_values() -> None:
    for fn in FUNCTIONS:
        assert "is_account_group_member('data_engineers')" in fn.ddl()


def test_catalog_has_no_violations() -> None:
    assert check_catalog() == []


def test_check_catalog_flags_unmasked_pii_and_type_mismatch() -> None:
    bad = Table(
        schema="gold",
        name="bad",
        grain="x",
        owner="o",
        description="d",
        retention="R2",
        primary_key=("id",),
        columns=(
            Column("id", "bigint", False, "id"),
            Column("email", "text", True, "email", "pii", "direct", None),
            Column("dob", "text", True, "dob", "pii", "quasi", "mask_birth_date"),
            Column("district_sk", "integer", False, "district"),
        ),
    )
    rules = sorted(v.rule for v in check_catalog([bad]))
    assert rules == ["G01", "ROWS", "TYPE"]


def test_gov_tables_created_with_primary_keys() -> None:
    for name in ("hash_salt", "region_group_map", "access_review", "pii_scan_result"):
        assert f"CREATE TABLE IF NOT EXISTS {{{{catalog}}}}.gov.{name} (" in SQL
    for name, (_, pk) in GOV_TABLES.items():
        assert f"CONSTRAINT {name}_pk PRIMARY KEY ({', '.join(pk)})" in SQL


def test_region_groups_match_terraform_names() -> None:
    assert region_group("south Moravia") == "analysts_south_moravia"
    assert region_group("Prague") == "analysts_prague"
    assert len(BERKA_REGIONS) == 8
    for r in BERKA_REGIONS:
        assert f"('{r}', '{region_group(r)}')" in SQL


def test_render_substitutes_catalog_and_salt() -> None:
    out = render(SQL, "e1_bank_dev")
    assert "{{" not in out
    assert "e1_bank_dev.gov.mask_id_bigint" in out
    assert "(SELECT salt FROM e1_bank_dev.gov.hash_salt WHERE is_current)" in out
    salt = "ab" * 32
    constant = render(SQL, "e1_bank_prod", "constant", salt)
    assert f"'{salt}'" in constant and "gov.hash_salt WHERE is_current" not in constant


@pytest.mark.parametrize("catalog", ["e1-bank", "x; DROP", ""])
def test_render_rejects_bad_catalog(catalog: str) -> None:
    with pytest.raises(ValueError):
        render(SQL, catalog)


def test_constant_mode_requires_hex_salt() -> None:
    with pytest.raises(ValueError):
        render(SQL, "e1_bank_dev", "constant", "not-hex'")


def test_statements_split_cleanly() -> None:
    stmts = statements(render(SQL, "e1_bank_dev"))
    assert stmts[0].startswith("CREATE SCHEMA IF NOT EXISTS e1_bank_dev.gov")
    assert all(not s.endswith(";") for s in stmts)
    creates = [s for s in stmts if s.startswith("CREATE OR REPLACE FUNCTION")]
    assert len(creates) == len(FUNCTIONS)
    assert not any(re.search(r";\s*\S", s) for s in creates), "one statement per chunk"


def test_generated_governance_sql_is_up_to_date() -> None:
    assert not is_stale(), "run: python -m e1.governance.policy"
    assert main(["--check"]) == 0
