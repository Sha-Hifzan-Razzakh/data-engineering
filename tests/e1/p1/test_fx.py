"""ECB rates to daily AED rates: parsing, carry-forward, the AED formula, loading."""

from __future__ import annotations

from datetime import date, timedelta
from decimal import ROUND_HALF_UP, Decimal
from typing import Any

import httpx
import psycopg
import pytest

from de_core.errors import PermanentSourceError
from de_core.state import migrate
from e1.p1 import fx
from e1.p1.gold_dims import load_fx
from tests.e1.p1.conftest import ECB_FIXTURE, p1

DEC = date(2026, 12, 1), date(2026, 12, 31)


def _obs() -> list[fx.Observation]:
    return fx.parse_ecb_csv(ECB_FIXTURE.read_text(encoding="utf-8"))


def test_ecb_url_uses_csvdata_and_both_series() -> None:
    url = fx.ecb_url(date(2021, 1, 1), date(2021, 1, 31))
    assert url == (
        "https://data-api.ecb.europa.eu/service/data/EXR/D.USD+CZK.EUR.SP00.A"
        "?startPeriod=2021-01-01&endPeriod=2021-01-31&format=csvdata"
    )


def test_parse_skips_empty_values_and_reads_both_currencies() -> None:
    obs = _obs()
    assert {o.currency for o in obs} == {"USD", "CZK"}
    assert all(o.per_eur > 0 for o in obs)
    # 2026-12-24 has one real CZK value and one empty row, which is skipped
    assert len([o for o in obs if o.currency == "CZK" and o.day == date(2026, 12, 24)]) == 1


def test_parse_rejects_missing_columns() -> None:
    with pytest.raises(PermanentSourceError, match="missing columns"):
        fx.parse_ecb_csv("KEY,TIME_PERIOD\nx,2026-01-01\n")


def test_every_calendar_day_has_a_rate() -> None:
    rows = fx.daily_rates(_obs(), *DEC)
    days = {r.rate_date for r in rows}
    assert days == {DEC[0] + timedelta(days=i) for i in range(31)}
    for cur in ("USD", "CZK", "AED"):
        assert len([r for r in rows if r.currency == cur]) == 31


def test_christmas_carries_the_last_published_rate() -> None:
    rows = {(r.currency, r.rate_date): r for r in fx.daily_rates(_obs(), *DEC)}
    eve = rows["USD", date(2026, 12, 24)]
    for day in (25, 26, 27):  # holiday, holiday + Saturday, Sunday
        r = rows["USD", date(2026, 12, day)]
        assert r.rate_carried_forward and r.source_date == date(2026, 12, 24)
        assert r.per_eur == eve.per_eur
        assert rows["CZK", date(2026, 12, day)].rate_carried_forward
    assert not rows["USD", date(2026, 12, 28)].rate_carried_forward
    assert not eve.rate_carried_forward


def test_aed_per_czk_formula_is_exact() -> None:
    obs = _obs()
    usd = next(o for o in obs if o.currency == "USD" and o.day == date(2026, 12, 10)).per_eur
    czk = next(o for o in obs if o.currency == "CZK" and o.day == date(2026, 12, 10)).per_eur
    expected = (usd / czk * Decimal("3.6725")).quantize(
        Decimal("0.00000001"), rounding=ROUND_HALF_UP
    )
    rows = {(r.currency, r.rate_date): r for r in fx.daily_rates(obs, *DEC)}
    assert rows["CZK", date(2026, 12, 10)].aed_per_unit == expected
    assert rows["USD", date(2026, 12, 10)].aed_per_unit == Decimal("3.6725")
    assert rows["AED", date(2026, 12, 10)].aed_per_unit == Decimal(1)
    assert rows["AED", date(2026, 12, 10)].per_eur == (usd * Decimal("3.6725")).quantize(
        Decimal("0.000001"), rounding=ROUND_HALF_UP
    )


def test_a_start_before_the_first_rate_fails() -> None:
    with pytest.raises(PermanentSourceError, match="no ECB USD rate on or before"):
        fx.daily_rates(_obs(), date(2026, 11, 1), date(2026, 11, 30))


def _client(status: int, body: str = "") -> httpx.Client:
    return httpx.Client(
        transport=httpx.MockTransport(lambda req: httpx.Response(status, text=body))
    )


def test_fetch_returns_csv_and_fails_fast_on_404() -> None:
    text = ECB_FIXTURE.read_text(encoding="utf-8")
    assert fx.fetch_ecb_csv(*DEC, client=_client(200, text)) == text
    with pytest.raises(PermanentSourceError, match="404"):
        fx.fetch_ecb_csv(*DEC, client=_client(404))


def _one(dsn: str, query: str, params: Any = None) -> Any:
    with psycopg.connect(dsn) as conn:
        row = conn.execute(query, params).fetchone()
    assert row is not None
    return row[0] if len(row) == 1 else row


@pytest.mark.db
def test_load_fx_fills_silver_and_reruns_change_nothing(pg_dsn: str) -> None:
    migrate.upgrade(pg_dsn)
    loaded = p1(pg_dsn)
    first = load_fx(loaded, dsn=pg_dsn, start=DEC[0], end=DEC[1], csv_path=ECB_FIXTURE)
    assert first.fx is not None and first.fx.inserted == 93 and first.fx.updated == 0
    assert _one(pg_dsn, "SELECT count(*) FROM silver.fx_rate_daily") == 93
    assert _one(
        pg_dsn,
        "SELECT rate_carried_forward, source_date FROM silver.fx_rate_daily"
        " WHERE currency = 'CZK' AND rate_date = '2026-12-25'",
    ) == (True, date(2026, 12, 24))
    assert _one(pg_dsn, "SELECT count(*) FROM bronze.ecb__exr") == first.fx.observations
    assert _one(pg_dsn, "SELECT status FROM ctl.run WHERE run_id = %s", (first.run_id,)) == (
        "succeeded"
    )

    again = load_fx(loaded, dsn=pg_dsn, start=DEC[0], end=DEC[1], csv_path=ECB_FIXTURE)
    assert again.fx is not None and (again.fx.inserted, again.fx.updated) == (0, 0)
