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
