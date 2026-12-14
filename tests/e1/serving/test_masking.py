from __future__ import annotations

import datetime as dt
import hashlib

import pytest

from e1.serving.api.settings import parse_tokens
from e1.serving.masking import Role, mask_id_bigint, mask_row, mask_value

SALT = "ab" * 16


def test_mask_id_bigint_matches_the_unity_catalog_formula() -> None:
    expected = int(hashlib.sha256(f"{SALT}1234".encode()).hexdigest()[:15], 16)
    assert mask_id_bigint(1234, SALT) == expected
    assert mask_id_bigint(None, SALT) is None


def test_analyst_sees_masked_values_and_data_engineer_raw() -> None:
    birth = dt.date(1985, 7, 20)
    assert mask_value("gold.dim_client", "birth_date", birth, Role.ANALYST, SALT) == dt.date(
        1985, 1, 1
    )
    assert mask_value("gold.dim_client", "gender", "F", Role.AUDITOR, SALT) is None
    assert mask_value("gold.dim_client", "birth_date", birth, Role.DATA_ENGINEER, SALT) == birth
    assert mask_value("gold.dim_account", "district_sk", 7, Role.ANALYST, SALT) == 7


def test_mask_row_only_touches_mapped_keys() -> None:
    row = {"client_id": 5, "note": "x"}
    out = mask_row(row, {"client_id": ("gold.dim_client", "client_id")}, Role.ANALYST, SALT)
    assert out["note"] == "x" and out["client_id"] == mask_id_bigint(5, SALT)


def test_parse_tokens_roles_and_regions() -> None:
    grants = parse_tokens("t1=data_engineer, t2=analyst:Prague|south Moravia ,t3=auditor")
    assert grants["t1"].role is Role.DATA_ENGINEER and grants["t1"].all_regions
    assert grants["t2"].regions == frozenset({"Prague", "south Moravia"})
    with pytest.raises(ValueError):
        parse_tokens("broken")
