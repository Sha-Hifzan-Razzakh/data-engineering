"""The single-source catalog is complete and consistent."""

from __future__ import annotations

import pytest

from e1.catalog.columns import TABLES, table
from e1.catalog.generate import main, stale_files
from e1.catalog.model import MASK_FUNCTIONS, ROW_FILTERS, to_uc_type


def test_every_pii_column_has_a_mask_and_kind() -> None:
    for t in TABLES:
        for c in t.columns:
            if c.classification == "pii":
                assert c.mask, f"{t.fqn}.{c.name} is pii without a mask"
                assert c.pii_kind, f"{t.fqn}.{c.name} is pii without a pii_kind"
            if c.mask:
                assert c.mask in MASK_FUNCTIONS, f"unknown mask {c.mask}"


def test_every_gold_table_has_owner_and_grain() -> None:
    gold = [t for t in TABLES if t.schema == "gold"]
    assert gold
    for t in gold:
        assert t.owner and t.grain, t.fqn


def test_keys_and_row_filters_point_at_real_columns() -> None:
    for t in TABLES:
        names = [c.name for c in t.columns]
        assert len(names) == len(set(names)), f"duplicate column in {t.fqn}"
        for k in t.primary_key:
            assert k in names, f"{t.fqn} primary key {k} missing"
        if t.row_filter:
            assert t.row_filter in ROW_FILTERS
            assert t.row_filter_column in names


def test_table_names_are_unique() -> None:
    fqns = [t.fqn for t in TABLES]
    assert len(fqns) == len(set(fqns))


def test_every_type_maps_to_spark() -> None:
    for t in TABLES:
        for c in t.columns:
            assert c.uc_type()


def test_type_mapping() -> None:
    assert to_uc_type("numeric(12,2)") == "DECIMAL(12,2)"
    assert to_uc_type("char(64)") == "STRING"
    assert to_uc_type("timestamptz") == "TIMESTAMP"
    with pytest.raises(ValueError):
        to_uc_type("jsonb")


def test_governance_register_masks_match_spec() -> None:
    assert table("gold.dim_client").column("birth_date").mask == "mask_birth_date"
    assert table("gold.dim_client").column("client_id").mask == "mask_id_bigint"
    assert table("silver.transaction").column("counterparty_account").mask == "mask_id_string"
    assert table("gold.fact_transaction").row_filter == "district_filter"
    assert table("gold.fact_loan").row_filter == "account_filter"


def test_generated_files_are_up_to_date() -> None:
    assert stale_files() == [], "run: python -m e1.catalog.generate"
    assert main(["--check"]) == 0
