"""``e1.p2.gold``: the gold DAG's callables on the fixture bank, return codes and the run lock."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import psycopg
import pytest

from de_core.engine.backfill import count_duplicates
from de_core.engine.lock import pipeline_lock
from de_core.errors import ReturnCode
from e1.p1.gold_dims import load_fx
from e1.p2 import gold
from tests.e1.p1.conftest import Bank, bank, silver_bank  # noqa: F401  (fixtures)
from tests.e1.p1.ecb_synth import write_synthetic_ecb

pytestmark = pytest.mark.db


@pytest.fixture
def ready(silver_bank: Bank, tmp_path: Path) -> Bank:  # noqa: F811
    ecb = write_synthetic_ecb(tmp_path / "ecb.csv", date(2020, 12, 1), date(2022, 12, 31))
    load_fx(
        silver_bank.loaded,
        dsn=silver_bank.dsn,
        start=date(2021, 1, 1),
        end=date(2022, 12, 31),
        csv_path=ecb,
    )
    return silver_bank


def test_dims_facts_reconcile_then_rerun_is_a_no_op(ready: Bank) -> None:
    dsn = ready.dsn
    assert gold.build_dimensions(dsn=dsn) == ReturnCode.SUCCESS
    assert gold.build_facts(dsn=dsn) == ReturnCode.SUCCESS
    assert gold.reconcile(dsn=dsn) == ReturnCode.SUCCESS
    # an asset event with nothing new in silver
    assert gold.build_dimensions(dsn=dsn) == ReturnCode.SUCCESS
    assert gold.build_facts(dsn=dsn) == ReturnCode.NO_NEW_DATA
    with psycopg.connect(dsn) as conn:
        assert count_duplicates(conn, "gold.fact_transaction", ["trans_id"]) == 0
        assert count_duplicates(conn, "gold.dim_account", ["account_id"]) == 0


def test_lock_held_returns_2_and_writes_nothing(ready: Bank) -> None:
    dsn = ready.dsn
    with pipeline_lock(dsn, ready.loaded.config.pipeline.id):
        assert gold.build_dimensions(dsn=dsn) == ReturnCode.NO_NEW_DATA
        assert gold.build_facts(dsn=dsn) == ReturnCode.NO_NEW_DATA
    with psycopg.connect(dsn) as conn:
        row = conn.execute("SELECT to_regclass('gold.fact_transaction')").fetchone()
        if row and row[0]:
            n = conn.execute("SELECT count(*) FROM gold.fact_transaction").fetchone()
            assert n is not None and n[0] == 0


def test_reconcile_without_a_replay_clock_returns_2(pg_dsn: str) -> None:
    from de_core.state import migrate

    migrate.upgrade(pg_dsn)
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        conn.execute("CREATE SCHEMA IF NOT EXISTS src")
        conn.execute("DROP TABLE IF EXISTS src.replay_clock")
    assert gold.reconcile(dsn=pg_dsn) == ReturnCode.NO_NEW_DATA
