"""Gold dimensions over the full Berka dataset. Run with ``BERKA_DATA_DIR=... --run-slow``."""

from __future__ import annotations

import os
from pathlib import Path

import psycopg
import pytest

from de_core.load import run_extract
from de_core.silver import run_silver
from de_core.state import migrate
from e1.p1.gold_dims import build_dims
from e1.replay import engine
from tests.e1.p1.conftest import p1


@pytest.mark.slow
def test_full_berka_dimensions(pg_dsn: str) -> None:
    data = os.environ.get("BERKA_DATA_DIR")
    if not data:
        pytest.skip("set BERKA_DATA_DIR to the Berka .asc files")
    migrate.upgrade(pg_dsn)
    engine.init(pg_dsn, Path(data))
    engine.advance(pg_dsn, 3000)
    loaded = p1(pg_dsn)
    run_id = run_extract(loaded, target_dsn=pg_dsn).run_id
    run_silver(loaded, dsn=pg_dsn, run_id=run_id)
    result = build_dims(loaded, dsn=pg_dsn)
    for s in result.steps:
        print(s.step, s.table, "inserted", s.inserted, "updated", s.updated, "inferred", s.inferred)
    with psycopg.connect(pg_dsn) as conn:
        counts = conn.execute(
            "SELECT (SELECT count(*) FROM gold.dim_account WHERE account_sk > 0),"
            " (SELECT count(*) FROM gold.dim_client WHERE client_sk > 0),"
            " (SELECT count(*) FROM gold.dim_district WHERE district_sk > 0),"
            " (SELECT count(*) FROM gold.dim_account"
            "  WHERE account_sk > 0 AND owner_client_sk = -1),"
            " (SELECT count(*) FROM gold.dim_account WHERE has_loan),"
            " (SELECT count(*) FROM gold.dim_account WHERE card_type IS NOT NULL)"
        ).fetchone()
    assert counts == (4_500, 5_369, 77, 0, 682, 892)
    assert result.step("040_inferred_owners").inferred == 0


@pytest.mark.slow
def test_full_berka_facts(pg_dsn: str, tmp_path: Path) -> None:
    """All 1,056,320 transactions reach gold, and the snapshot reconciles to src balances.

    Rates are synthetic (real ECB layout, made-up values): the sandbox cannot reach the ECB.
    """
    import time
    from datetime import date

    from e1.p1.gold_dims import load_fx
    from e1.p1.gold_facts import build_facts
    from tests.e1.p1.ecb_synth import write_synthetic_ecb

    data = os.environ.get("BERKA_DATA_DIR")
    if not data:
        pytest.skip("set BERKA_DATA_DIR to the Berka .asc files")
    migrate.upgrade(pg_dsn)
    engine.init(pg_dsn, Path(data))
    engine.advance(pg_dsn, 3000)
    loaded = p1(pg_dsn)
    run_id = run_extract(loaded, target_dsn=pg_dsn).run_id
    run_silver(loaded, dsn=pg_dsn, run_id=run_id)
    ecb = write_synthetic_ecb(tmp_path / "ecb.csv", date(2020, 12, 1), date(2027, 12, 31))
    load_fx(loaded, dsn=pg_dsn, start=date(2021, 1, 1), end=date(2027, 12, 31), csv_path=ecb)
    build_dims(loaded, dsn=pg_dsn)

    started = time.monotonic()
    result = build_facts(loaded, dsn=pg_dsn)
    elapsed = time.monotonic() - started
    for s in result.steps:
        print(f"{s.step:32} {s.table:34} {s.rows:>10,}")
    print(f"facts build {elapsed:.1f} s, clock {result.clock}")
    assert result.return_code == 0
    assert all(r.matches for r in result.reconciliation)

    with psycopg.connect(pg_dsn) as conn:
        counts = conn.execute(
            "SELECT (SELECT count(*) FROM gold.fact_transaction),"
            " (SELECT count(*) FROM gold.fact_transaction_default),"
            " (SELECT count(*) FROM gold.fact_loan),"
            " (SELECT count(*) FROM gold.fact_loan WHERE finished_date_sk IS NOT NULL),"
            " (SELECT count(*) FROM gold.fact_account_balance_daily),"
            " (SELECT count(*) FROM gold.agg_account_month)"
        ).fetchone()
        balances = conn.execute(
            "SELECT (SELECT sum(closing_balance_czk) FROM gold.fact_account_balance_daily"
            "        WHERE balance_date = %s),"
            "       (SELECT sum(current_balance) FROM src.account)",
            (result.clock,),
        ).fetchone()
        maturity_beyond = conn.execute(
            "SELECT count(*) FROM gold.fact_loan l JOIN gold.dim_date d"
            " ON d.date_sk = l.maturity_date_sk WHERE d.date > DATE '2027-12-31'"
        ).fetchone()
    assert counts is not None and balances is not None and maturity_beyond is not None
    print("counts", counts, "balances", balances, "maturities after 2027", maturity_beyond[0])
    assert counts[0] == 1_056_320
    assert counts[1] == 0
    assert counts[2] == 682
    assert counts[3] == 234
    assert balances[0] == balances[1]

    again = build_facts(loaded, dsn=pg_dsn)
    assert again.return_code == 2 and again.changed == 0
