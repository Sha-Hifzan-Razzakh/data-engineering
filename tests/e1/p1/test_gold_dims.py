"""P1 gold dimensions on the fixture bank: content, unknown and inferred members, reruns."""

from __future__ import annotations

from datetime import date
from typing import Any

import psycopg
import pytest
from typer.testing import CliRunner

from de_core.cli import app
from e1.p1.gold_dims import DATE_END, DATE_START, build_dims, ensure_gold_dimensions, load_fx
from tests.e1.p1.conftest import ECB_FIXTURE, P1_PIPELINE, Bank

pytestmark = pytest.mark.db
DIMS = ("gold.dim_date", "gold.dim_district", "gold.dim_client", "gold.dim_account")


def one(dsn: str, query: str, params: Any = None) -> Any:
    with psycopg.connect(dsn) as conn:
        row = conn.execute(query, params).fetchone()
    assert row is not None
    return row[0] if len(row) == 1 else row


def snapshot(dsn: str) -> dict[str, list[tuple[Any, ...]]]:
    with psycopg.connect(dsn) as conn:
        return {t: conn.execute(f"SELECT * FROM {t} ORDER BY 1").fetchall() for t in DIMS}


def test_dimensions_built_from_silver(silver_bank: Bank) -> None:
    dsn = silver_bank.dsn
    load_fx(
        silver_bank.loaded,
        dsn=dsn,
        start=date(2026, 12, 1),
        end=date(2026, 12, 31),
        csv_path=ECB_FIXTURE,
    )
    result = build_dims(silver_bank.loaded, dsn=dsn)

    days = (DATE_END - DATE_START).days + 1
    assert result.step("010_dim_date").inserted == days
    assert one(dsn, "SELECT count(*) FROM gold.dim_date WHERE date_sk > 0") == days
    assert one(dsn, "SELECT count(*) FROM gold.dim_district WHERE district_sk > 0") == 2
    assert one(dsn, "SELECT count(*) FROM gold.dim_client WHERE client_sk > 0") == 4
    assert one(dsn, "SELECT count(*) FROM gold.dim_account WHERE account_sk > 0") == 3

    # account 1: owner client 1, one authorised user, a classic card, no loan
    assert one(
        dsn,
        "SELECT a.statement_frequency, c.client_id, a.authorised_user_count, a.card_type,"
        " a.has_loan, a.is_inferred FROM gold.dim_account a"
        " JOIN gold.dim_client c ON c.client_sk = a.owner_client_sk WHERE a.account_id = 1",
    ) == ("monthly", 1, 1, "classic", False, False)
    assert one(
        dsn,
        "SELECT d.district_id, a.has_loan, a.card_type FROM gold.dim_account a"
        " JOIN gold.dim_district d ON d.district_sk = a.district_sk WHERE a.account_id = 2",
    ) == (69, True, None)
    # client 1: birth number 706213 -> woman born 1970-12-13, shifted +28 years
    assert one(
        dsn, "SELECT birth_date, birth_year, gender FROM gold.dim_client WHERE client_id = 1"
    ) == (date(1998, 12, 13), 1998, "F")
    assert one(dsn, "SELECT age_band FROM gold.dim_client WHERE client_id = 1") != "unknown"
    # crimes per 1,000 inhabitants for Prague: 99,107 / 1,204,953
    assert one(
        dsn, "SELECT crimes_96_per_1000 FROM gold.dim_district WHERE district_id = 1"
    ) == pytest.approx(82.25, abs=0.01)

    # dim_date: UAE weekend and ECB working days from silver.fx_rate_daily
    assert one(
        dsn,
        "SELECT is_ecb_working_day, is_weekend, day_name FROM gold.dim_date"
        " WHERE date = '2026-12-24'",
    ) == (True, False, "Thursday")
    assert (
        one(dsn, "SELECT is_ecb_working_day FROM gold.dim_date WHERE date = '2026-12-25'") is False
    )
    assert one(dsn, "SELECT is_weekend FROM gold.dim_date WHERE date = '2026-12-26'") is True
    assert one(dsn, "SELECT is_month_end FROM gold.dim_date WHERE date = '2024-02-29'") is True
    assert one(dsn, "SELECT date_sk FROM gold.dim_date WHERE date = '2026-12-31'") == 20261231


def test_unknown_members_present(silver_bank: Bank) -> None:
    build_dims(silver_bank.loaded, dsn=silver_bank.dsn)
    for table, key in (
        ("gold.dim_date", "date_sk"),
        ("gold.dim_district", "district_sk"),
        ("gold.dim_client", "client_sk"),
        ("gold.dim_account", "account_sk"),
    ):
        assert one(silver_bank.dsn, f"SELECT count(*) FROM {table} WHERE {key} = -1") == 1


def test_rebuild_is_idempotent(silver_bank: Bank) -> None:
    dsn = silver_bank.dsn
    build_dims(silver_bank.loaded, dsn=dsn, as_of=date(2026, 12, 31))
    before = snapshot(dsn)
    again = build_dims(silver_bank.loaded, dsn=dsn, as_of=date(2026, 12, 31))
    assert again.changed == 0
    assert snapshot(dsn) == before
    assert one(dsn, "SELECT status FROM ctl.run WHERE run_id = %s", (again.run_id,)) == (
        "succeeded"
    )


def test_inferred_account_completes_in_place(silver_bank: Bank) -> None:
    dsn = silver_bank.dsn
    with psycopg.connect(dsn) as conn:
        ensure_gold_dimensions(conn)
        conn.commit()
        sk = conn.execute("SELECT gold.ensure_inferred_account(2)").fetchone()
        orphan = conn.execute("SELECT gold.ensure_inferred_account(999)").fetchone()
        conn.commit()
    assert sk is not None and orphan is not None
    assert one(
        dsn, "SELECT is_inferred, opened_date FROM gold.dim_account WHERE account_id = 2"
    ) == (True, None)

    build_dims(silver_bank.loaded, dsn=dsn)
    row = one(
        dsn,
        "SELECT account_sk, is_inferred, opened_date IS NOT NULL, has_loan"
        " FROM gold.dim_account WHERE account_id = 2",
    )
    assert row == (sk[0], False, True, True)
    # a fact for an account the bank never had stays inferred
    assert one(
        dsn, "SELECT account_sk, is_inferred FROM gold.dim_account WHERE account_id = 999"
    ) == (orphan[0], True)


def test_missing_owner_gets_an_inferred_client(silver_bank: Bank) -> None:
    dsn = silver_bank.dsn
    with psycopg.connect(dsn) as conn:
        conn.execute("UPDATE silver.client SET is_deleted = true WHERE client_id = 2")
        conn.commit()
    result = build_dims(silver_bank.loaded, dsn=dsn)
    assert result.step("040_inferred_owners").inferred == 1
    assert one(
        dsn,
        "SELECT c.client_id, c.is_inferred FROM gold.dim_account a"
        " JOIN gold.dim_client c ON c.client_sk = a.owner_client_sk WHERE a.account_id = 2",
    ) == (2, True)

    with psycopg.connect(dsn) as conn:
        conn.execute("UPDATE silver.client SET is_deleted = false WHERE client_id = 2")
        conn.commit()
    sk = one(dsn, "SELECT client_sk FROM gold.dim_client WHERE client_id = 2")
    build_dims(silver_bank.loaded, dsn=dsn)
    assert one(
        dsn, "SELECT client_sk, is_inferred, gender FROM gold.dim_client WHERE client_id = 2"
    ) == (sk, False, "M")


def test_cli_gold_dims(silver_bank: Bank) -> None:
    res = CliRunner().invoke(
        app, ["gold", "dims", "-p", str(P1_PIPELINE), "--target-dsn", silver_bank.dsn]
    )
    assert res.exit_code == 0, res.output
    assert "050_dim_account" in res.output
    res = CliRunner().invoke(
        app,
        [
            "fx",
            "bootstrap",
            "-p",
            str(P1_PIPELINE),
            "--csv",
            str(ECB_FIXTURE),
            "--start",
            "2026-12-01",
            "--end",
            "2026-12-31",
            "--target-dsn",
            silver_bank.dsn,
        ],
    )
    assert res.exit_code == 0, res.output
    assert "93 daily rows" in res.output
