"""``e1.p2.ecb.load_rates``: the ``e1_ecb_rates`` DAG callable over the P1 FX implementation."""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path
from typing import Any

import psycopg
import pytest

from de_core.errors import ReturnCode
from de_core.state import migrate
from e1.p2 import ecb
from tests.e1.p1.conftest import ECB_FIXTURE

# Thursday 24 Dec 19:30 Dubai -> Monday 28 Dec 19:30 Dubai: covers Christmas and a weekend.
START = "2026-12-24T19:30:00+04:00"
END = "2026-12-28T19:30:00+04:00"


def _one(dsn: str, query: str, params: Any = None) -> Any:
    with psycopg.connect(dsn) as conn:
        row = conn.execute(query, params).fetchone()
    assert row is not None
    return row[0] if len(row) == 1 else row


def test_interval_days_are_dubai_calendar_days() -> None:
    start = datetime.fromisoformat("2026-12-24T15:30:00+00:00")
    end = datetime.fromisoformat("2026-12-28T15:30:00+00:00")
    assert ecb.interval_days(start, end) == (date(2026, 12, 24), date(2026, 12, 28))
    # 22:00 UTC is already the next day in Dubai
    late = datetime.fromisoformat("2026-12-24T22:00:00+00:00")
    assert ecb.interval_days(late, late) == (date(2026, 12, 25), date(2026, 12, 25))


@pytest.mark.db
def test_christmas_carries_the_previous_rate_and_rerun_changes_nothing(pg_dsn: str) -> None:
    migrate.upgrade(pg_dsn)
    code = ecb.load_rates(START, END, dsn=pg_dsn, csv_path=ECB_FIXTURE)
    assert code == ReturnCode.SUCCESS
    assert _one(
        pg_dsn,
        "SELECT rate_carried_forward, source_date FROM silver.fx_rate_daily"
        " WHERE currency = 'USD' AND rate_date = '2026-12-25'",
    ) == (True, date(2026, 12, 24))
    # every day of the interval has USD, CZK and AED (X02)
    assert (
        _one(
            pg_dsn,
            "SELECT count(*) FROM silver.fx_rate_daily WHERE rate_date BETWEEN %s AND %s",
            (date(2026, 12, 24), date(2026, 12, 28)),
        )
        == 5 * 3
    )
    assert ecb.load_rates(START, END, dsn=pg_dsn, csv_path=ECB_FIXTURE) == ReturnCode.NO_NEW_DATA


@pytest.mark.db
def test_a_rate_of_zero_or_below_returns_3(pg_dsn: str, tmp_path: Path) -> None:
    migrate.upgrade(pg_dsn)
    bad = tmp_path / "ecb_bad.csv"
    text = ECB_FIXTURE.read_text(encoding="utf-8")
    bad.write_text(text.replace("2026-12-24,1.0518,A", "2026-12-24,-1.0518,A"), encoding="utf-8")
    assert (
        ecb.load_rates(START, END, dsn=pg_dsn, csv_path=bad)
        == ReturnCode.QUALITY_THRESHOLD_BREACHED
    )
    # nothing landed: the load ran in one transaction that rolled back
    assert _one(pg_dsn, "SELECT to_regclass('silver.fx_rate_daily') IS NULL") is True
    assert _one(pg_dsn, "SELECT status FROM ctl.run ORDER BY run_id DESC LIMIT 1") == "failed"


@pytest.mark.db
def test_a_permanent_source_error_returns_4(pg_dsn: str, tmp_path: Path) -> None:
    migrate.upgrade(pg_dsn)
    broken = tmp_path / "ecb_broken.csv"
    broken.write_text("KEY,TIME_PERIOD\nEXR,2026-12-24\n", encoding="utf-8")
    assert ecb.load_rates(START, END, dsn=pg_dsn, csv_path=broken) == ReturnCode.FAILURE


@pytest.mark.db
def test_missing_days_reports_gaps_per_currency(pg_dsn: str) -> None:
    migrate.upgrade(pg_dsn)
    assert ecb.load_rates(START, END, dsn=pg_dsn, csv_path=ECB_FIXTURE) == ReturnCode.SUCCESS
    with psycopg.connect(pg_dsn) as conn:
        conn.execute(
            "DELETE FROM silver.fx_rate_daily WHERE currency = 'CZK' AND rate_date = '2026-12-26'"
        )
        gaps = ecb.missing_days(conn, date(2026, 12, 24), date(2026, 12, 28))
    assert gaps == {"CZK": 1}
