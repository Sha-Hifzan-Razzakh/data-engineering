"""FDIC BankFind task callables for the ``e1_fdic_weekly`` DAG.

* ``refresh(endpoint="institutions")``: full refresh of every institution (weekly).
* ``refresh(endpoint="history")``: structure-change events processed since the newest one
  already loaded (minus a 7-day overlap for late corrections), filtered on ``PROCDATE``.
* ``load_financials()``: the next quarter of ``/financials`` after the newest one in silver,
  catching up one quarter per ``ctl.run`` until FDIC has no newer quarter (return code 2).
* ``build_gold()``: refreshes ``gold.bank_quarter`` from changed silver rows.

The FDIC API takes one Elasticsearch-style ``filters`` string, not separate date parameters,
so the quarter and the history window are added to the configured params here. Every callable
returns a de_core return code (0-4) for the DAG factory's quality gate.
"""

from __future__ import annotations

import logging
from datetime import UTC, date, datetime, timedelta
from typing import Any, Literal

import httpx
import psycopg

from de_core.config.loader import LoadedConfig
from de_core.config.models import ParamValue
from de_core.db import connect
from de_core.errors import ConfigError, ReturnCode
from de_core.pipeline import build_gold as build_gold_tables
from de_core.pipeline import run_entity
from e1.p2.common import load_pipeline, parse_when, target_dsn

log = logging.getLogger(__name__)

SOURCE = "fdic"
#: First quarter loaded when silver is empty: the start of the shifted Berka window (2021).
FINANCIALS_START = date(2021, 3, 31)
#: History window start when silver is empty.
HISTORY_START = date(2010, 1, 1)
#: Re-read this many days of history before the newest processed date already loaded.
HISTORY_OVERLAP = timedelta(days=7)

Endpoint = Literal["institutions", "history"]

# Return codes ranked by how much a caller needs to know (3 outranks 1 outranks 0).
_SEVERITY = {
    ReturnCode.SUCCESS: 0,
    ReturnCode.SUCCESS_WITH_QUARANTINE: 1,
    ReturnCode.QUALITY_THRESHOLD_BREACHED: 2,
}


# --------------------------------------------------------------------------- quarter dates


def quarter_end(day: date) -> date:
    """The last day of ``day``'s calendar quarter."""
    first_month_next = ((day.month - 1) // 3 + 1) * 3 + 1
    if first_month_next > 12:
        return date(day.year, 12, 31)
    return date(day.year, first_month_next, 1) - timedelta(days=1)


def is_quarter_end(day: date) -> bool:
    return quarter_end(day) == day


def next_quarter_end(day: date) -> date:
    """The quarter end after ``day``'s quarter."""
    return quarter_end(quarter_end(day) + timedelta(days=1))


def last_completed_quarter_end(today: date) -> date:
    """The newest quarter end on or before ``today``."""
    end = quarter_end(today)
    return end if end == today else quarter_end(end - timedelta(days=92))


def repdte(day: date) -> str:
    """FDIC's ``REPDTE`` form, ``YYYYMMDD``."""
    return day.strftime("%Y%m%d")


# --------------------------------------------------------------------------- helpers


def with_params(loaded: LoadedConfig, entity: str, params: dict[str, ParamValue]) -> LoadedConfig:
    """A copy of ``loaded`` whose ``entity`` sends ``params`` on top of its configured ones.

    The config hash is kept: the run is still the configured pipeline, with a filter added.
    """
    cfg = loaded.config
    entities = []
    found = False
    for e in cfg.entities:
        if e.name == entity:
            if e.http is None:
                raise ConfigError(f"entity {entity!r} has no http settings")
            http = e.http.model_copy(update={"params": {**e.http.params, **params}})
            e = e.model_copy(update={"http": http})
            found = True
        entities.append(e)
    if not found:
        raise ConfigError(f"pipeline {cfg.pipeline.id} has no entity {entity!r}")
    return LoadedConfig(
        cfg.model_copy(update={"entities": entities}), loaded.config_hash, loaded.path
    )


def _scalar_date(conn: psycopg.Connection, query: str, table: str) -> date | None:
    """``query`` over ``table`` if the table exists (it is created on the first run)."""
    row = conn.execute("SELECT to_regclass(%s) IS NOT NULL", (table,)).fetchone()
    if not row or not row[0]:
        return None
    value = conn.execute(query).fetchone()
    return value[0] if value and value[0] is not None else None


def newest_quarter(conn: psycopg.Connection) -> date | None:
    """The newest ``quarter_end`` in ``silver.bank_financials``."""
    return _scalar_date(
        conn,
        "SELECT max(quarter_end) FROM silver.bank_financials WHERE NOT is_deleted",
        "silver.bank_financials",
    )


def history_since(conn: psycopg.Connection) -> date:
    """Start of the next history window: newest processed date minus the overlap."""
    newest = _scalar_date(
        conn, "SELECT max(processed_date) FROM silver.bank_history", "silver.bank_history"
    )
    return newest - HISTORY_OVERLAP if newest else HISTORY_START


def _as_date(value: str | date | datetime | None) -> date | None:
    when = parse_when(value)
    return when.date() if when else None


def _log(step: str, result: Any) -> None:
    log.info(
        "fdic %s finished",
        step,
        extra={
            "run": result.run_id,
            "code": int(result.return_code),
            "landed": result.landed,
            "merged": result.merged,
            "quarantined": result.quarantined,
        },
    )


# --------------------------------------------------------------------------- callables


def refresh(
    endpoint: Endpoint = "institutions",
    since: str | date | datetime | None = None,
    dsn: str | None = None,
    transport: httpx.BaseTransport | None = None,
    **_: Any,
) -> int:
    """Institutions (full) or history (since a processed date) into bronze and silver."""
    loaded = load_pipeline(SOURCE)
    with connect(target_dsn(dsn), autocommit=True) as conn:
        if endpoint == "institutions":
            result = run_entity(conn, loaded, "institution", mode="api", transport=transport)
        elif endpoint == "history":
            start = _as_date(since) or history_since(conn)
            filtered = with_params(
                loaded, "history", {"filters": f"PROCDATE:[{start.isoformat()} TO *]"}
            )
            result = run_entity(conn, filtered, "history", mode="api", transport=transport)
        else:
            raise ConfigError(f"unknown FDIC endpoint {endpoint!r} (institutions, history)")
    _log(endpoint, result)
    return int(result.return_code)


def load_financials(
    quarter: str | date | datetime | None = None,
    catch_up: bool = True,
    max_quarters: int = 24,
    today: str | date | datetime | None = None,
    dsn: str | None = None,
    transport: httpx.BaseTransport | None = None,
    **_: Any,
) -> int:
    """Load the next quarter(s) of financials; return code 2 when there is no newer quarter.

    ``quarter`` loads exactly that quarter end. Otherwise the run starts after the newest
    quarter in silver (``FINANCIALS_START`` when empty) and, with ``catch_up``, keeps going
    one quarter per ``ctl.run`` until FDIC returns nothing, a quarter breaches the quality
    threshold, ``max_quarters`` is reached, or the next quarter hasn't ended yet.
    """
    loaded = load_pipeline(SOURCE)
    explicit = _as_date(quarter)
    if explicit is not None and not is_quarter_end(explicit):
        raise ConfigError(f"{explicit} is not a quarter end")
    limit = _as_date(today) or datetime.now(UTC).date()
    newest_ended = last_completed_quarter_end(limit)
    codes: list[ReturnCode] = []
    with connect(target_dsn(dsn), autocommit=True) as conn:
        if explicit is not None:
            pending = [explicit]
        else:
            newest = newest_quarter(conn)
            pending = []
            q = next_quarter_end(newest) if newest else FINANCIALS_START
            while q <= newest_ended and len(pending) < (max_quarters if catch_up else 1):
                pending.append(q)
                q = next_quarter_end(q)
        for q in pending:
            filtered = with_params(loaded, "financials", {"filters": f"REPDTE:{repdte(q)}"})
            result = run_entity(conn, filtered, "financials", mode="api", transport=transport)
            _log(f"financials {q}", result)
            code = ReturnCode(result.return_code)
            if code == ReturnCode.NO_NEW_DATA:
                break
            codes.append(code)
            if code == ReturnCode.QUALITY_THRESHOLD_BREACHED:
                break
    if not codes:
        log.info("fdic financials: no new quarter", extra={"after": str(newest_ended)})
        return int(ReturnCode.NO_NEW_DATA)
    return int(max(codes, key=lambda c: _SEVERITY[c]))


def build_gold(dsn: str | None = None, **_: Any) -> int:
    """Refresh ``gold.bank_quarter`` from changed silver rows; returns the return code."""
    loaded = load_pipeline(SOURCE)
    with connect(target_dsn(dsn), autocommit=True) as conn:
        run_id, code = build_gold_tables(conn, loaded)
    log.info("fdic gold finished", extra={"run": run_id, "code": int(code)})
    return int(code)
