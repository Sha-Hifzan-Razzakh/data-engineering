"""Parquet export round-trips a table with the catalog's types."""

from __future__ import annotations

import datetime as dt
from decimal import Decimal
from pathlib import Path

import psycopg
import pytest

from e1.catalog.columns import table
from e1.catalog.export import export_tables
from e1.catalog.generate import postgres_ddl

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
