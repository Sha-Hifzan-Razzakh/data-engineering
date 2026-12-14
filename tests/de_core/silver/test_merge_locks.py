"""Silver MERGEs take the table-level lock, so parallel runs serialise and add no duplicates."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor

import psycopg
import pytest

from de_core.engine.backfill import count_duplicates
from de_core.silver import run as silver_run
from de_core.silver import run_silver
from tests.de_core.merge_lock_spy import LockSpy
from tests.de_core.silver.conftest import Bank

pytestmark = pytest.mark.db


def test_every_silver_target_is_locked(bank: Bank, monkeypatch: pytest.MonkeyPatch) -> None:
    spy = LockSpy(hold=0)
    monkeypatch.setattr(silver_run, "lock_tables", spy)
    run_silver(bank.loaded, dsn=bank.dsn, run_id=bank.run_id)
    expected = {e.silver for e in bank.loaded.config.entities if e.silver}
    assert spy.tables() == expected | {"ctl.quality_rule"}


def test_parallel_silver_runs_serialise_and_leave_no_duplicates(
    bank: Bank, monkeypatch: pytest.MonkeyPatch
) -> None:
    spy = LockSpy(hold=0.3)
    monkeypatch.setattr(silver_run, "lock_tables", spy)
    with ThreadPoolExecutor(max_workers=3) as pool:
        futures = [
            pool.submit(run_silver, bank.loaded, dsn=bank.dsn, run_id=bank.run_id) for _ in range(3)
        ]
        results = [f.result() for f in futures]
    assert len(results) == 3
    spy.assert_serialised("silver.transaction")
    with psycopg.connect(bank.dsn) as conn:
        assert count_duplicates(conn, "silver.transaction", ["trans_id"]) == 0
        assert count_duplicates(conn, "silver.account", ["account_id"]) == 0
