"""Parquet export round-trips a table with the catalog's types."""

from __future__ import annotations

import datetime as dt
from decimal import Decimal
from pathlib import Path

import psycopg
import pytest

from e1.catalog.columns import TABLES, table
from e1.catalog.export import export_tables
from e1.catalog.generate import postgres_ddl
from e1.p1.ecb_synth import write_synthetic_ecb
from e1.p1.gold_dims import build_dims, load_fx
from e1.p1.gold_facts import build_facts
from tests.e1.p1.conftest import Bank, bank, p1, silver_bank

__all__ = ["bank", "p1", "silver_bank"]

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")


@pytest.mark.db
def test_export_round_trips_fx_rates(pg_dsn: str, tmp_path: Path) -> None:
    fx = table("silver.fx_rate_daily")
    rows = [
        (
            "AED",
            dt.date(2026, 12, 24),
            Decimal("3.876543"),
            Decimal("1.00000000"),
            dt.date(2026, 12, 24),
            False,
        ),
        (
            "AED",
            dt.date(2026, 12, 25),
            Decimal("3.876543"),
            Decimal("1.00000000"),
            dt.date(2026, 12, 24),
            True,
        ),
        (
            "CZK",
            dt.date(2026, 12, 24),
            Decimal("24.950000"),
            Decimal("0.15537000"),
            dt.date(2026, 12, 24),
            False,
        ),
    ]
    with psycopg.connect(pg_dsn) as conn:
        conn.execute("CREATE SCHEMA silver")
        conn.execute(postgres_ddl(fx))
        with conn.cursor() as cur:
            cur.executemany(
                "INSERT INTO silver.fx_rate_daily VALUES (%s, %s, %s, %s, %s, %s)", rows
            )

    [result] = export_tables(pg_dsn, tmp_path, [fx])
    assert result.rows == 3
    got = pq.read_table(result.path)
    assert got.schema.field("per_eur").type == pa.decimal128(18, 6)
    assert got.schema.field("rate_date").type == pa.date32()
    assert got.column("rate_carried_forward").to_pylist() == [False, True, False]
    assert got.column("per_eur").to_pylist()[2] == Decimal("24.950000")


@pytest.mark.db
def test_export_empty_table_writes_schema(pg_dsn: str, tmp_path: Path) -> None:
    code_map = table("silver.code_map")
    with psycopg.connect(pg_dsn) as conn:
        conn.execute("CREATE SCHEMA silver")
        conn.execute(postgres_ddl(code_map))
    [result] = export_tables(pg_dsn, tmp_path, [code_map])
    assert result.rows == 0
    assert pq.read_table(result.path).column_names == ["domain", "code", "english"]


@pytest.mark.db
def test_export_p1_database_from_fixture_bank(silver_bank: Bank, tmp_path: Path) -> None:
    """Every catalog table exports from a real P1 build, unknown and inferred members included."""
    dsn = silver_bank.dsn
    ecb = write_synthetic_ecb(tmp_path / "ecb.csv", dt.date(2020, 12, 1), dt.date(2022, 12, 31))
    load_fx(
        silver_bank.loaded,
        dsn=dsn,
        start=dt.date(2021, 1, 1),
        end=dt.date(2022, 12, 31),
        csv_path=ecb,
    )
    # an inferred client (owner missing from silver) and an inferred account (no account row)
    with psycopg.connect(dsn) as conn:
        conn.execute("UPDATE silver.client SET is_deleted = true WHERE client_id = 2")
    build_dims(silver_bank.loaded, dsn=dsn)
    with psycopg.connect(dsn) as conn:
        conn.execute("SELECT gold.ensure_inferred_account(999)")
    build_facts(silver_bank.loaded, dsn=dsn)

    results = {r.table: r for r in export_tables(dsn, tmp_path / "out")}
    assert set(results) == {t.fqn for t in TABLES}
    for fqn in ("gold.dim_client", "gold.dim_account", "gold.fact_transaction"):
        assert results[fqn].rows > 0, fqn
    clients = pq.read_table(results["gold.dim_client"].path).to_pylist()
    by_id = {c["client_id"]: c for c in clients}
    assert by_id[-1]["birth_date"] is None and by_id[-1]["_run_id"] is not None
    assert by_id[2]["is_inferred"] and by_id[2]["gender"] is None
    accounts = pq.read_table(results["gold.dim_account"].path).to_pylist()
    assert {a["account_id"] for a in accounts if a["is_inferred"]} == {999}
    assert all(a["_run_id"] is not None for a in accounts)
