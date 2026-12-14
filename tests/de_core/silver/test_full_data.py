"""Silver over the full Berka dataset. Run with ``BERKA_DATA_DIR=... pytest --run-slow``."""

from __future__ import annotations

import os
from pathlib import Path

import psycopg
import pytest

from de_core.errors import ReturnCode
from de_core.load import run_extract
from de_core.silver import run_silver
from de_core.state import migrate
from e1.replay import engine
from tests.de_core.silver.conftest import p1


@pytest.mark.slow
def test_full_berka_silver_reconciles(pg_dsn: str) -> None:
    data = os.environ.get("BERKA_DATA_DIR")
    if not data:
        pytest.skip("set BERKA_DATA_DIR to the Berka .asc files")
    migrate.upgrade(pg_dsn)
    engine.init(pg_dsn, Path(data))
    engine.advance(pg_dsn, 3000)
    loaded = p1(pg_dsn)
    run_id = run_extract(loaded, target_dsn=pg_dsn).run_id
    result = run_silver(loaded, dsn=pg_dsn, run_id=run_id)
    for e in result.entities:
        print(
            e.entity,
            "bronze",
            e.bronze_rows,
            "silver",
            e.staged,
            "quarantined",
            e.quarantined_source + e.quarantined_target,
            "fixed",
            e.fixed,
            "warnings",
            {k.split(".")[-1]: v for k, v in e.warnings.items()},
        )
    assert result.return_code in (ReturnCode.SUCCESS, ReturnCode.SUCCESS_WITH_QUARANTINE)
    for e in result.entities:
        assert e.reconciled, e
    tx = next(e for e in result.entities if e.entity == "transaction")
    assert tx.bronze_rows == 1_056_320
    with psycopg.connect(pg_dsn) as conn:
        row = conn.execute(
            "SELECT (SELECT count(*) FROM silver.transaction)"
            " + (SELECT count(*) FROM quarantine.transaction WHERE run_id = %s)",
            (run_id,),
        ).fetchone()
    assert row == (1_056_320,)
