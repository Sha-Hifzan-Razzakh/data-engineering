"""``engine run`` over the full Berka dataset. Run with ``BERKA_DATA_DIR=... --run-slow``.

The P1 acceptance checks at full size (first run, rerun, one change, one delete) and the full
rebuild of silver and gold from bronze, which must finish in under 10 minutes.
"""

from __future__ import annotations

import os
import time
from datetime import date
from pathlib import Path
from typing import Any

import psycopg
import pytest

import e1.p1.engine_steps  # noqa: F401  (registers the P1 gold step)
from de_core.engine import run_pipeline
from de_core.errors import ReturnCode
from de_core.silver import reconcile_keys
from de_core.state import migrate
from e1.p1.gold_dims import load_fx
from e1.replay import engine
from tests.e1.p1.conftest import p1
from tests.e1.p1.ecb_synth import write_synthetic_ecb

REBUILD_BUDGET_S = 600


def one(dsn: str, query: str, params: Any = None) -> Any:
    with psycopg.connect(dsn) as conn:
        row = conn.execute(query, params).fetchone()
    assert row is not None
    return row[0] if len(row) == 1 else row


@pytest.mark.slow
def test_full_berka_engine_runs_and_rebuild(pg_dsn: str, tmp_path: Path) -> None:
    data = os.environ.get("BERKA_DATA_DIR")
    if not data:
        pytest.skip("set BERKA_DATA_DIR to the Berka .asc files")
    migrate.upgrade(pg_dsn)
    engine.init(pg_dsn, Path(data))
    engine.advance(pg_dsn, 3000)
    loaded = p1(pg_dsn)
    ecb = write_synthetic_ecb(tmp_path / "ecb.csv", date(2020, 12, 1), date(2027, 12, 31))
    load_fx(loaded, dsn=pg_dsn, start=date(2021, 1, 1), end=date(2027, 12, 31), csv_path=ecb)

    started = time.monotonic()
    first = run_pipeline(loaded, dsn=pg_dsn)
    print(f"first engine run {time.monotonic() - started:.1f} s")
    assert first.return_code == ReturnCode.SUCCESS
    assert one(pg_dsn, "SELECT count(*) FROM gold.fact_transaction") == 1_056_320
    rows_written = one(
        pg_dsn, "SELECT rows_written FROM ctl.run WHERE run_id = %s", (first.run_id,)
    )
    assert rows_written == one(
        pg_dsn,
        "SELECT (SELECT count(*) FROM bronze.berka__trans WHERE _run_id = %(r)s)"
        " + (SELECT count(*) FROM bronze.berka__account WHERE _run_id = %(r)s)"
        " + (SELECT count(*) FROM bronze.berka__client WHERE _run_id = %(r)s)"
        " + (SELECT count(*) FROM bronze.berka__disp WHERE _run_id = %(r)s)"
        " + (SELECT count(*) FROM bronze.berka__district WHERE _run_id = %(r)s)"
        " + (SELECT count(*) FROM bronze.berka__loan WHERE _run_id = %(r)s)"
        " + (SELECT count(*) FROM bronze.berka__order WHERE _run_id = %(r)s)"
        " + (SELECT count(*) FROM bronze.berka__card WHERE _run_id = %(r)s)",
        {"r": first.run_id},
    )

    # rerun: nothing changes
    high = one(pg_dsn, "SELECT max(_run_id) FROM silver.transaction")
    again = run_pipeline(loaded, dsn=pg_dsn)
    assert again.return_code in (ReturnCode.SUCCESS, ReturnCode.NO_NEW_DATA)
    assert one(pg_dsn, "SELECT max(_run_id) FROM silver.transaction") == high
    assert again.gold is not None and again.gold.rows == 0

    # one amount change: one silver row, one fact row
    trans_id = one(pg_dsn, "SELECT min(trans_id) FROM src.transaction")
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        conn.execute(
            "UPDATE src.transaction SET amount = amount + 1, updated_at = now()"
            " WHERE trans_id = %s",
            (trans_id,),
        )
    changed = run_pipeline(loaded, dsn=pg_dsn)
    assert changed.return_code == ReturnCode.SUCCESS
    assert (
        one(pg_dsn, "SELECT count(*) FROM silver.transaction WHERE _run_id = %s", (changed.run_id,))
        == 1
    )
    assert (
        one(
            pg_dsn,
            "SELECT count(*) FROM gold.fact_transaction WHERE _run_id = %s",
            (changed.run_id,),
        )
        == 1
    )

    # one source delete: flagged by reconcile, gone from gold
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        conn.execute("DELETE FROM src.transaction WHERE trans_id = %s", (trans_id,))
    reconcile_keys(loaded, dsn=pg_dsn, entities=["transaction"])
    assert run_pipeline(loaded, dsn=pg_dsn).return_code in (
        ReturnCode.SUCCESS,
        ReturnCode.NO_NEW_DATA,
    )
    assert one(pg_dsn, "SELECT count(*) FROM gold.fact_transaction") == 1_056_319

    # full rebuild of silver and gold from bronze, timed
    started = time.monotonic()
    rebuilt = run_pipeline(loaded, dsn=pg_dsn, rebuild_layer="silver")
    elapsed = time.monotonic() - started
    print(f"full rebuild from bronze {elapsed:.1f} s ({len(rebuilt.silver)} bronze runs)")
    assert rebuilt.return_code == ReturnCode.SUCCESS
    assert elapsed < REBUILD_BUDGET_S
    assert one(pg_dsn, "SELECT count(*) FROM silver.transaction WHERE NOT is_deleted") == 1_056_319
    assert one(pg_dsn, "SELECT count(*) FROM gold.fact_transaction") == 1_056_319
