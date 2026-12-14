from __future__ import annotations

from typing import Any

import psycopg
import pytest
from psycopg.rows import dict_row

from e1.serving import segments
from tests.e1.serving.conftest import MONTH


def _cells(dsn: str) -> list[dict[str, Any]]:
    with psycopg.connect(dsn, row_factory=dict_row) as conn:
        return conn.execute(
            "SELECT * FROM gold.agg_customer_segment ORDER BY region, client_count NULLS FIRST"
        ).fetchall()


def test_generated_sql_files_are_up_to_date() -> None:
    assert segments.stale_files() == []


def test_databricks_variant_uses_spark_functions() -> None:
    sql = segments.databricks_sql("e1_bank_dev")
    assert "e1_bank_dev.gold.agg_account_month" in sql
    assert "last_day(" in sql and "months_between(" in sql and ":run_id" in sql
    assert "INTERVAL" not in sql


@pytest.mark.db
def test_segment_cells_under_10_clients_are_suppressed(gold_dsn: str) -> None:
    rows = {(r["region"], r["age_band"]): r for r in _cells(gold_dsn)}
    a = rows[("Prague", "25-34")]
    b = rows[("Prague", "45-54")]
    c = rows[("Prague", "65 and over")]
    d = rows[("south Moravia", "35-44")]
    assert a["suppressed"] is False and a["client_count"] == 12
    assert b["suppressed"] and b["suppression_reason"] == "primary"
    assert b["client_count"] is None and b["total_balance_aed"] is None
    assert c["suppressed"] and c["suppression_reason"] == "secondary"
    assert d["suppressed"] is False and d["client_count"] == 15


@pytest.mark.db
def test_bands_and_product_mix(gold_dsn: str) -> None:
    rows = {(r["region"], r["age_band"]): r for r in _cells(gold_dsn)}
    assert rows[("Prague", "25-34")]["balance_band_aed"] == "5k-20k"
    assert rows[("Prague", "45-54")]["product_mix"] == "card"
    assert rows[("Prague", "65 and over")]["product_mix"] == "loan"
    assert rows[("south Moravia", "35-44")]["balance_band_aed"] == "below 0"
    assert {r["snapshot_month"] for r in rows.values()} == {MONTH}


@pytest.mark.db
def test_unsuppressed_measures_add_up(gold_dsn: str) -> None:
    a = next(r for r in _cells(gold_dsn) if r["age_band"] == "25-34")
    assert a["account_count"] == 12
    assert a["total_balance_aed"] == 120_000
    assert a["avg_balance_aed"] == 10_000
    assert a["problem_loan_count"] == 0
