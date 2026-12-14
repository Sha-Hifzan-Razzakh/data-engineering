"""Access review queries and CSV export."""

from __future__ import annotations

import csv
from datetime import date
from pathlib import Path

import pytest

from e1.governance.access_review import (
    grants_query,
    pii_reads_query,
    pii_tables,
    principal_type,
    quarter_label,
    review_rows,
    write_csv,
)


@pytest.mark.parametrize(
    ("d", "label"),
    [
        (date(2027, 1, 1), "2027-Q1"),
        (date(2027, 6, 30), "2027-Q2"),
        (date(2026, 12, 11), "2026-Q4"),
    ],
)
def test_quarter_label(d: date, label: str) -> None:
    assert quarter_label(d) == label


def test_pii_tables_from_catalog() -> None:
    names = pii_tables("e1_bank_prod")
    assert "e1_bank_prod.gold.dim_client" in names
    assert "e1_bank_prod.silver.transaction" in names
    assert "e1_bank_prod.gold.fact_transaction" not in names


def test_pii_reads_query_targets_audit_table() -> None:
    q = pii_reads_query("e1_bank_prod", days=7)
    assert "FROM system.access.audit" in q
    assert "INTERVAL 7 DAYS" in q
    assert "'e1_bank_prod.gold.dim_client'" in q
    with pytest.raises(ValueError):
        pii_reads_query("e1_bank_prod", days=0)


def test_grants_query_reads_privilege_views() -> None:
    q = grants_query("e1_bank_dev")
    assert "e1_bank_dev.information_schema.table_privileges" in q
    assert "e1_bank_dev.information_schema.schema_privileges" in q
    with pytest.raises(ValueError):
        grants_query("bad name")


def test_principal_types() -> None:
    assert principal_type("a.khan@example.ae") == "user"
    assert principal_type("0f8fad5b-d9cb-469f-a165-70867728950e") == "service_principal"
    assert principal_type("analysts_prague") == "group"


def test_review_rows_dedupe_and_csv(tmp_path: Path) -> None:
    grants = [
        {
            "principal": "analysts",
            "securable": "e1_bank_prod.gold.fact_loan",
            "privilege": "SELECT",
        },
        {
            "principal": "analysts",
            "securable": "e1_bank_prod.gold.fact_loan",
            "privilege": "SELECT",
        },
        {"principal": "a@b.ae", "securable": "e1_bank_prod.gold", "privilege": "USE SCHEMA"},
    ]
    rows = review_rows(grants, date(2027, 2, 1), start_id=10)
    assert [r.review_id for r in rows] == [10, 11]
    assert {r.review_quarter for r in rows} == {"2027-Q1"}
    out = tmp_path / "review.csv"
    assert write_csv(rows, out) == 2
    with out.open() as fh:
        read = list(csv.DictReader(fh))
    assert read[0]["principal"] == "a@b.ae" and read[0]["principal_type"] == "user"
    assert read[1]["decision"] == ""
