"""Three CFPB intervals in parallel threads: MERGEs never interleave, no duplicate keys."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

import psycopg
import pytest

from de_core.engine.backfill import count_duplicates
from de_core.pipeline import api_pipeline, build_gold, run_entity
from de_core.state.migrate import upgrade
from tests.de_core.merge_lock_spy import LockSpy
from tests.de_core.pipeline.helpers import CfpbReplay, load_cfpb

pytestmark = pytest.mark.db

DAY0 = datetime(2024, 11, 28, 2, tzinfo=UTC)


def _interval(dsn: str, day: int) -> int:
    start = DAY0 + timedelta(days=day)
    with psycopg.connect(dsn, autocommit=True) as conn:
        result = run_entity(
            conn,
            load_cfpb(),
            "complaint",
            mode="api",
            interval=(start, start + timedelta(days=1)),
            transport=CfpbReplay().transport,
            sleep=lambda _: None,
            prepare=False,
        )
    return int(result.return_code)


def test_three_parallel_intervals_serialise_on_silver_complaint(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    upgrade(pg_dsn)
    with psycopg.connect(pg_dsn, autocommit=True) as conn:  # first load creates the tables
        run_entity(conn, load_cfpb(), "complaint", mode="bulk", transport=CfpbReplay().transport)
        before = conn.execute("SELECT count(*) FROM silver.complaint").fetchone()
    spy = LockSpy(hold=0.3)
    monkeypatch.setattr(api_pipeline, "lock_tables", spy)
    with ThreadPoolExecutor(max_workers=3) as pool:
        codes = list(pool.map(lambda d: _interval(pg_dsn, d), range(3)))
    assert all(c in (0, 1, 2) for c in codes), codes
    spy.assert_serialised("silver.complaint")
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        assert count_duplicates(conn, "silver.complaint", ["complaint_id"]) == 0
        after = conn.execute("SELECT count(*) FROM silver.complaint").fetchone()
        assert before is not None and after is not None and after[0] >= before[0]
        build_gold(conn, load_cfpb())
        assert count_duplicates(conn, "gold.fact_complaint", ["complaint_id"]) == 0
