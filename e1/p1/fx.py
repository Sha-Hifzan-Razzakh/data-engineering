"""ECB reference rates to daily AED rates (Overview tab, Money; ADR-007).

ECB publishes no AED rate, so AED comes through the euro and the US dollar peg::

    AED per CZK = (USD per EUR / CZK per EUR) x 3.6725

ECB publishes on its working days only. Every calendar day gets a row: weekends and ECB
holidays carry the last published rate forward with ``rate_carried_forward = true`` and the
ECB date it came from in ``source_date``.

P1 runs this once as a bootstrap; P2's ``e1_ecb_rates`` DAG (PR-15) schedules the same
:func:`load_rates` for daily updates.
"""

from __future__ import annotations

import csv
import io
import logging
from bisect import bisect_right
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from datetime import date, timedelta
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from pathlib import Path
from typing import Any

import httpx
import psycopg

from de_core.errors import PermanentSourceError, RetryPolicy, TransientSourceError, retry

log = logging.getLogger(__name__)

ECB_DATA_URL = "https://data-api.ecb.europa.eu/service/data/EXR"
#: Daily spot reference rates of USD and CZK against the euro.
ECB_SERIES = "D.USD+CZK.EUR.SP00.A"
USD_PEG = Decimal("3.6725")  # AED per USD
#: Shifted Berka replay range (1993-1998 + 28 years) plus a year of headroom for dim_date.
DEFAULT_START = date(2021, 1, 1)
DEFAULT_END = date(2027, 12, 31)
#: Days fetched before ``start`` so the first days can carry a rate forward.
LOOKBACK_DAYS = 14
CURRENCIES = ("USD", "CZK")

SQL_DIR = Path(__file__).resolve().parents[2] / "sql" / "e1" / "p1"
FX_DDL = SQL_DIR / "silver" / "000_fx_rate_daily.sql"

_PER_EUR = Decimal("0.000001")
_AED = Decimal("0.00000001")


@dataclass(frozen=True)
class Observation:
    """One ECB rate: units of ``currency`` per euro on an ECB working day."""

    currency: str
    day: date
    per_eur: Decimal
    series_key: str | None = None


@dataclass(frozen=True)
class FxRow:
    """One row of ``silver.fx_rate_daily``."""

    currency: str
    rate_date: date
    per_eur: Decimal
    aed_per_unit: Decimal
    source_date: date

    @property
    def rate_carried_forward(self) -> bool:
        return self.source_date < self.rate_date


@dataclass
class FxLoadResult:
    observations: int = 0
    rows: int = 0
    inserted: int = 0
    updated: int = 0
    carried_forward: int = 0
    first_date: date | None = None
    last_date: date | None = None
    missing: dict[str, int] = field(default_factory=dict)


class NonPositiveRateError(PermanentSourceError):
    """ECB returned a rate of zero or below (quality rule X01): fail the run, don't retry."""


def ecb_url(start: date, end: date, series: str = ECB_SERIES) -> str:
    """The ECB Data Portal CSV URL for ``series`` between ``start`` and ``end``."""
    return (
        f"{ECB_DATA_URL}/{series}?startPeriod={start.isoformat()}"
        f"&endPeriod={end.isoformat()}&format=csvdata"
    )


def _http_retryable(exc: BaseException) -> bool:
    return isinstance(exc, TransientSourceError)


@retry(RetryPolicy(max_attempts=4, base_delay=2.0), retry_on=_http_retryable)
def fetch_ecb_csv(
    start: date, end: date, *, client: httpx.Client | None = None, timeout: float = 60.0
) -> str:
    """Download the ECB CSV. 429 and 5xx are retried; other errors fail at once."""
    url = ecb_url(start, end)
    owned = client is None
    http = client or httpx.Client(timeout=timeout, follow_redirects=True)
    try:
        try:
            resp = http.get(url, headers={"Accept": "text/csv"})
        except httpx.TransportError as exc:
            raise TransientSourceError(f"ECB request failed: {exc}") from exc
    finally:
        if owned:
            http.close()
    if resp.status_code == 429 or resp.status_code >= 500:
        raise TransientSourceError(f"ECB returned {resp.status_code} for {url}")
    if resp.status_code != 200:
        raise PermanentSourceError(f"ECB returned {resp.status_code} for {url}")
    return resp.text


def parse_ecb_csv(text: str) -> list[Observation]:
    """Parse ECB ``format=csvdata`` output (columns KEY, CURRENCY, TIME_PERIOD, OBS_VALUE ...).

    Rows with an empty or non-numeric ``OBS_VALUE`` are skipped; missing columns are an error.
    """
    reader = csv.DictReader(io.StringIO(text.lstrip("﻿")))
    needed = {"CURRENCY", "TIME_PERIOD", "OBS_VALUE"}
    if reader.fieldnames is None or not needed <= set(reader.fieldnames):
        raise PermanentSourceError(
            f"ECB CSV is missing columns {sorted(needed - set(reader.fieldnames or []))}"
        )
    out: list[Observation] = []
    for row in reader:
        raw = (row.get("OBS_VALUE") or "").strip()
        if not raw or raw.upper() == "NAN":
            continue
        try:
            value = Decimal(raw)
        except InvalidOperation:
            log.warning("skipping non-numeric ECB value %r", raw)
            continue
        if value <= 0:
            raise NonPositiveRateError(f"ECB rate must be above zero, got {raw}")
        out.append(
            Observation(
                currency=row["CURRENCY"].strip().upper(),
                day=date.fromisoformat(row["TIME_PERIOD"].strip()),
                per_eur=value,
                series_key=(row.get("KEY") or None),
            )
        )
    return out


def _days(start: date, end: date) -> Iterable[date]:
    d = start
    while d <= end:
        yield d
        d += timedelta(days=1)


def aed_per_czk(usd_per_eur: Decimal, czk_per_eur: Decimal) -> Decimal:
    """AED for one koruna: (USD per EUR / CZK per EUR) x 3.6725, to 8 decimals."""
    return (usd_per_eur / czk_per_eur * USD_PEG).quantize(_AED, rounding=ROUND_HALF_UP)


def daily_rates(observations: Sequence[Observation], start: date, end: date) -> list[FxRow]:
    """One USD, CZK and AED row for every calendar day in ``[start, end]``.

    Each day takes the latest observation on or before it. A day earlier than the first
    observation of either currency raises, because no rate can be carried into it.
    """
    if end < start:
        raise ValueError("end is before start")
    series: dict[str, list[Observation]] = {c: [] for c in CURRENCIES}
    for ob in observations:
        if ob.currency in series:
            series[ob.currency].append(ob)
    for cur, obs in series.items():
        obs.sort(key=lambda o: o.day)
        if not obs or obs[0].day > start:
            first = obs[0].day.isoformat() if obs else "none"
            raise PermanentSourceError(
                f"no ECB {cur} rate on or before {start.isoformat()} (first: {first}); "
                f"fetch from at least {LOOKBACK_DAYS} days earlier"
            )
    days_of = {c: [o.day for o in obs] for c, obs in series.items()}

    def latest(cur: str, day: date) -> Observation:
        i = bisect_right(days_of[cur], day) - 1
        return series[cur][i]

    rows: list[FxRow] = []
    for day in _days(start, end):
        usd, czk = latest("USD", day), latest("CZK", day)
        q_usd = usd.per_eur.quantize(_PER_EUR, rounding=ROUND_HALF_UP)
        q_czk = czk.per_eur.quantize(_PER_EUR, rounding=ROUND_HALF_UP)
        rows.append(FxRow("USD", day, q_usd, USD_PEG.quantize(_AED), usd.day))
        rows.append(
            FxRow(
                "CZK",
                day,
                q_czk,
                aed_per_czk(usd.per_eur, czk.per_eur),
                min(usd.day, czk.day),  # the rate is as old as its older input
            )
        )
        rows.append(
            FxRow(
                "AED",
                day,
                (usd.per_eur * USD_PEG).quantize(_PER_EUR, rounding=ROUND_HALF_UP),
                Decimal(1).quantize(_AED),
                usd.day,
            )
        )
    return rows


def ensure_fx_tables(conn: psycopg.Connection[Any]) -> None:
    conn.execute(FX_DDL.read_text(encoding="utf-8"))


def land_observations(
    conn: psycopg.Connection[Any],
    observations: Sequence[Observation],
    *,
    run_id: int | None,
    source_ref: str,
) -> int:
    """Append raw observations to ``bronze.ecb__exr`` (immutable, for lineage)."""
    with conn.cursor().copy(
        "COPY bronze.ecb__exr (currency, time_period, obs_value, series_key, _run_id, _source_ref)"
        " FROM STDIN"
    ) as copy:
        for ob in observations:
            copy.write_row((ob.currency, ob.day, ob.per_eur, ob.series_key, run_id, source_ref))
    return len(observations)


def load_rates(
    conn: psycopg.Connection[Any], rows: Sequence[FxRow], *, run_id: int | None
) -> tuple[int, int]:
    """Upsert rows into ``silver.fx_rate_daily``; unchanged rows are left alone.

    Returns (inserted, updated).
    """
    conn.execute(
        "CREATE TEMP TABLE IF NOT EXISTS _fx_stage"
        " (LIKE silver.fx_rate_daily INCLUDING DEFAULTS) ON COMMIT DROP"
    )
    conn.execute("TRUNCATE _fx_stage")
    with conn.cursor().copy(
        "COPY _fx_stage (currency, rate_date, per_eur, aed_per_unit, source_date,"
        " rate_carried_forward, _run_id) FROM STDIN"
    ) as copy:
        for r in rows:
            copy.write_row(
                (
                    r.currency,
                    r.rate_date,
                    r.per_eur,
                    r.aed_per_unit,
                    r.source_date,
                    r.rate_carried_forward,
                    run_id,
                )
            )
    flags = conn.execute(
        """
        INSERT INTO silver.fx_rate_daily AS t (
            currency, rate_date, per_eur, aed_per_unit, source_date, rate_carried_forward,
            _run_id, _updated_at
        )
        SELECT currency, rate_date, per_eur, aed_per_unit, source_date, rate_carried_forward,
               _run_id, now()
        FROM _fx_stage
        ON CONFLICT (currency, rate_date) DO UPDATE SET
            per_eur = EXCLUDED.per_eur,
            aed_per_unit = EXCLUDED.aed_per_unit,
            source_date = EXCLUDED.source_date,
            rate_carried_forward = EXCLUDED.rate_carried_forward,
            _run_id = EXCLUDED._run_id,
            _updated_at = now()
        WHERE (t.per_eur, t.aed_per_unit, t.source_date)
              IS DISTINCT FROM (EXCLUDED.per_eur, EXCLUDED.aed_per_unit, EXCLUDED.source_date)
        RETURNING (xmax = 0)
        """
    ).fetchall()
    inserted = sum(1 for (f,) in flags if f)
    return inserted, len(flags) - inserted


def bootstrap(
    conn: psycopg.Connection[Any],
    *,
    start: date = DEFAULT_START,
    end: date = DEFAULT_END,
    csv_path: Path | None = None,
    fetch: Callable[[date, date], str] | None = None,
    run_id: int | None = None,
) -> FxLoadResult:
    """Load ECB rates for ``[start, end]`` from a CSV file or the ECB API, inside ``conn``'s
    current transaction (the caller commits)."""
    if csv_path is not None:
        text, ref = csv_path.read_text(encoding="utf-8"), f"file:{csv_path.name}"
    else:
        fetcher = fetch or (lambda s, e: fetch_ecb_csv(s, e))
        since = start - timedelta(days=LOOKBACK_DAYS)
        text, ref = fetcher(since, end), ecb_url(since, end)
    observations = [o for o in parse_ecb_csv(text) if o.day <= end]
    ensure_fx_tables(conn)
    land_observations(conn, observations, run_id=run_id, source_ref=ref)
    rows = daily_rates(observations, start, end)
    inserted, updated = load_rates(conn, rows, run_id=run_id)
    return FxLoadResult(
        observations=len(observations),
        rows=len(rows),
        inserted=inserted,
        updated=updated,
        carried_forward=sum(1 for r in rows if r.rate_carried_forward and r.currency == "USD"),
        first_date=start,
        last_date=end,
    )
