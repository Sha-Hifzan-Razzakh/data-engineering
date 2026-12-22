"""The catalog of named, read-only data queries (docs/assist/SPEC.md section 4).

Each entry is a :class:`CatalogQuery`: the public :class:`~de_assist.types.QuerySpec` (what the
planner and the API see), a pydantic params model, the SQL and the as-of SQL. The SQL lives
here as Python string constants (the wheel ships no ``.sql`` files): one ``SELECT``/``WITH``
each, psycopg ``%(name)s`` placeholders, no semicolons. Every query ends with
``LIMIT %(fetch_limit)s`` (the executor passes ``limit + 1`` to see whether there were more).

The as-of SQL repeats the query's filters (the shared ``WITH`` text is one constant used by
both) and returns one row ``(data_as_of, business_as_of, run_ids)`` over every row in scope,
not only the rows returned under the limit:

* ``ctl`` queries: ``data_as_of`` is the latest ``ended_at`` of the runs in scope (only ends at
  or before ``as_of`` count); ``business_as_of`` is the replay date of ``src.replay_clock`` when
  a P1 run is in scope (the Berka replay is P1's business clock); ``run_ids`` are those runs.
* ``gold`` queries: ``data_as_of`` is ``max(_updated_at)`` of the rows in scope,
  ``business_as_of`` the latest month start or quarter end, ``run_ids`` their ``_run_id``.

Two queries read tables whose names are only known at run time (quarantine tables listed in
``ctl.pipeline_entity``); they build their SQL with ``psycopg.sql`` (identifiers quoted) from
templates kept here, and are just as read-only.

History. ``ctl.run``, ``ctl.watermark`` and gold rows are updated in place, so ``as_of`` can
only hide what started (or was written) later; it cannot bring back an older value. Each
description says what that means for its rows, so an answer can say so.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal

import psycopg
from psycopg import sql as psql
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from de_assist.data.asof import MAX_RUN_IDS, WindowKind, utc
from de_assist.data.errors import UnknownQuery
from de_assist.types import QuerySpec
from de_core.inspect.db import qualified
from de_core.inspect.quarantine import layout
from de_core.validate.quarantine import QUARANTINE_NAMES, is_engine_layout

#: The pipeline whose business time is the Berka replay clock (``src.replay_clock``).
REPLAY_PIPELINE = "e1_p1_core_banking"
#: Columns of an API-layout quarantine table (``de_core.pipeline``) that are bookkeeping, not data.
API_QUARANTINE_NAMES = frozenset(
    {"rule_id", "reason", "status", "resolved_run_id", "_run_id", "_ingested_at"}
)

RunStatus = Literal["running", "succeeded", "failed", "skipped"]
QuarantineStatus = Literal["open", "resolved", "discarded"]


# --- params ------------------------------------------------------------------------------------


class QueryParams(BaseModel):
    """Params every query accepts (SPEC 4.1). Times without a zone are taken as UTC."""

    model_config = ConfigDict(extra="forbid")

    pipeline_id: str | None = Field(None, description="Only this pipeline (ctl.pipeline id).")
    entity: str | None = Field(None, description="Only this entity of the pipeline.")
    since: datetime | None = Field(None, description="Start of the window (inclusive).")
    until: datetime | None = Field(
        None, description="End of the window (inclusive); default as_of, else now."
    )
    days: int = Field(
        7, ge=1, le=3660, description="Window length in days when since is not given."
    )
    as_of: datetime | None = Field(
        None, description="Read history up to this time: later runs and rows are hidden."
    )
    status: str | None = Field(None, description="Only rows with this status.")
    limit: int = Field(500, ge=1, le=50_000, description="Most rows to return.")

    @field_validator("since", "until", "as_of")
    @classmethod
    def _utc(cls, value: datetime | None) -> datetime | None:
        return None if value is None else utc(value)

    @model_validator(mode="after")
    def _window_order(self) -> QueryParams:
        if self.since is not None and self.until is not None and self.since > self.until:
            raise ValueError("since must not be after until")
        return self


class RunParams(QueryParams):
    status: RunStatus | None = Field(None, description="Only runs with this status.")


class StepParams(QueryParams):
    status: RunStatus | None = Field(None, description="Only steps with this status.")


class PipelinesStatusParams(QueryParams):
    status: RunStatus | None = Field(
        None, description="Only pipelines whose latest run has this status."
    )


class FreshnessParams(QueryParams):
    pass


class ReconciliationParams(RunParams):
    mismatches_only: bool = Field(False, description="Only checks that did not match source.")


class ObservationParams(RunParams):
    metric: str | None = Field(None, description="Only this metric (volume, p50:amount_czk, ...).")


class QuarantineParams(QueryParams):
    status: QuarantineStatus | None = Field(
        None, description="Only quarantined rows with this status (open, resolved, discarded)."
    )


class QuarantineSampleParams(QuarantineParams):
    pipeline_id: str = Field(description="Pipeline of the quarantine table.")
    entity: str = Field(description="Entity whose quarantine table to sample.")
    limit: int = Field(50, ge=1, le=50_000, description="Most rows to return.")


class GoldParams(QueryParams):
    pass


class ComplaintParams(GoldParams):
    product: str | None = Field(None, description="Only this CFPB product.")


class MortgageParams(GoldParams):
    area_name: str | None = Field(None, description="Only this Dubai area.")


class BankQuarterParams(GoldParams):
    cert: int | None = Field(None, description="Only this FDIC certificate number.")
    quarter: str | None = Field(
        None, pattern=r"^\d{4}Q[1-4]$", description="Only this quarter, like 2024Q1."
    )


class MatchMetricsParams(RunParams):
    metric: str | None = Field(None, description="Only this metric (precision, ...).")
    breached_only: bool = Field(False, description="Only metrics outside their band.")


# --- shared SQL text ---------------------------------------------------------------------------

#: Runs in scope: pipeline filter and as_of (a run is visible once it has started).
_RUNS = """
    SELECT r.* FROM ctl.run AS r
    WHERE (%(pipeline_id)s::text IS NULL OR r.pipeline_id = %(pipeline_id)s)
      AND (%(as_of)s::timestamptz IS NULL OR r.started_at <= %(as_of)s)"""
_RUN_WINDOW = """
      AND r.started_at >= %(since)s AND r.started_at <= %(until)s"""
_RUN_STATUS = """
      AND (%(status)s::text IS NULL OR r.status = %(status)s)"""
_RUN_ENTITY = """
      AND (%(entity)s::text IS NULL OR EXISTS (
          SELECT 1 FROM ctl.step_log AS se
          WHERE se.run_id = r.run_id AND se.entity = %(entity)s))"""


def _seconds(end: str, start: str) -> str:
    return f"round(extract(epoch FROM {end} - {start})::numeric, 3)::float8"


#: as-of tail of ctl queries; needs a CTE ``scope(run_id)`` of the runs the rows come from.
_CTL_AS_OF = f"""
SELECT
    (SELECT max(r.ended_at) FROM ctl.run AS r
     WHERE r.run_id IN (SELECT s.run_id FROM scope AS s)
       AND (%(as_of)s::timestamptz IS NULL OR r.ended_at <= %(as_of)s)) AS data_as_of,
    (SELECT c.replay_date::timestamp AT TIME ZONE 'UTC' FROM src.replay_clock AS c
     WHERE c.id = 1
       AND (%(as_of)s::timestamptz IS NULL OR c.advanced_at <= %(as_of)s)
       AND EXISTS (SELECT 1 FROM ctl.run AS r
                   WHERE r.run_id IN (SELECT s.run_id FROM scope AS s)
                     AND r.pipeline_id = '{REPLAY_PIPELINE}')) AS business_as_of,
    ARRAY(SELECT DISTINCT s.run_id FROM scope AS s WHERE s.run_id IS NOT NULL
          ORDER BY s.run_id DESC LIMIT {MAX_RUN_IDS}) AS run_ids"""

#: as-of tail of gold queries; needs a CTE ``scope(_run_id, _updated_at, business)``.
_GOLD_AS_OF = f"""
SELECT
    max(s._updated_at) AS data_as_of,
    max(s.business) AS business_as_of,
    ARRAY(SELECT DISTINCT s2._run_id FROM scope AS s2
          ORDER BY s2._run_id DESC LIMIT {MAX_RUN_IDS}) AS run_ids
FROM scope AS s"""

#: Gold rows visible at as_of (tables that keep ``_updated_at``).
_GOLD_AS_OF_FILTER = "(%(as_of)s::timestamptz IS NULL OR g._updated_at <= %(as_of)s)"
#: A month falls in the window when it overlaps it.
_MONTH_WINDOW = """
      AND (%(since)s::timestamptz IS NULL
           OR g.month_start >= date_trunc('month', %(since)s::timestamptz AT TIME ZONE 'UTC')::date)
      AND (%(until)s::timestamptz IS NULL
           OR g.month_start <= (%(until)s::timestamptz AT TIME ZONE 'UTC')::date)"""
_MONTH_BUSINESS = "g.month_start::timestamp AT TIME ZONE 'UTC'"
_LIMIT = "\nLIMIT %(fetch_limit)s"

_HISTORY_RUNS = (
    " ctl.run rows are updated in place: with as_of, runs that started later are hidden, but a"
    " run that was still going at as_of shows its final status and counts."
)
_HISTORY_GOLD = (
    " Gold rows are overwritten in place, so with as_of rows rewritten after it are hidden"
    " (not shown with their older values)."
)
_RUN_WINDOW_NOTE = (
    " Window: runs started in [since, until], default the 7 days (days) before until"
    " (as_of or now)."
)
_BUSINESS_WINDOW_NOTE = (
    " since/until filter business time (the month or quarter), only when given; days is ignored."
)


# --- the catalog entry -------------------------------------------------------------------------


Statement = psql.SQL | psql.Composed


@dataclass(frozen=True)
class Plan:
    """What one execution runs: rendered statements and what is missing or to be masked."""

    sql: Statement
    as_of_sql: Statement
    missing: tuple[str, ...] = ()
    pii: tuple[tuple[str, str], ...] = ()
    """``(pipeline_id, entity)`` pairs whose ``is_pii`` columns are masked in the rows."""
    skip: bool = False
    """Nothing to read (no such table configured): the result is empty, nothing is run."""


Builder = Callable[[psycopg.Connection[Any], QueryParams], Plan]


@dataclass(frozen=True)
class CatalogQuery:
    """One named query: public spec, params model, SQL, as-of SQL, how its window works."""

    name: str
    description: str
    grain: str
    columns: tuple[str, ...]
    sources: tuple[str, ...]
    params_model: type[QueryParams]
    sql: str
    """The query (static queries) or its template (dynamic ones)."""
    as_of_sql: str
    window: WindowKind
    required: tuple[str, ...] = ()
    """Tables that may be absent (pipeline not deployed): checked with ``to_regclass`` first."""
    builder: Builder | None = None
    """Set for queries whose tables are only known at run time."""
    templates: tuple[str, ...] = field(default=())
    """Extra SQL templates of a dynamic query (checked by the SQL safety test)."""

    @property
    def spec(self) -> QuerySpec:
        return QuerySpec(
            name=self.name,
            description=self.description,
            params_schema=self.params_model.model_json_schema(),
            columns=self.columns,
            sources=self.sources,
            grain=self.grain,
        )

    def statements(self) -> tuple[str, ...]:
        """Every SQL text of the entry: query, as-of query and templates."""
        return (self.sql, self.as_of_sql, *self.templates)

    def plan(self, conn: psycopg.Connection[Any], params: QueryParams) -> Plan:
        if self.builder is not None:
            return self.builder(conn, params)
        missing = tuple(t for t in self.required if not _exists(conn, t))
        return Plan(psql.SQL(self.sql), psql.SQL(self.as_of_sql), missing=missing)


def _exists(conn: psycopg.Connection[Any], table: str) -> bool:
    row = conn.execute("SELECT to_regclass(%s) IS NOT NULL", (table,)).fetchone()
    return bool(row and row[0])


# --- ctl queries -------------------------------------------------------------------------------

_PIPELINES_STATUS_WITH = f"""
WITH runs AS ({_RUNS}
),
last_run AS (
    SELECT DISTINCT ON (pipeline_id) pipeline_id, run_id, status, return_code, started_at,
           ended_at
    FROM runs ORDER BY pipeline_id, started_at DESC, run_id DESC
),
last_ok AS (
    SELECT DISTINCT ON (pipeline_id) pipeline_id, run_id, ended_at
    FROM runs WHERE status = 'succeeded' ORDER BY pipeline_id, started_at DESC, run_id DESC
),
win AS (
    SELECT pipeline_id, count(*) AS runs, count(*) FILTER (WHERE status = 'failed') AS failed
    FROM runs WHERE started_at >= %(since)s AND started_at <= %(until)s
    GROUP BY pipeline_id
),
result AS (
    SELECT p.pipeline_id, p.version, p.enabled,
           (SELECT count(*) FROM ctl.pipeline_entity AS e
            WHERE e.pipeline_id = p.pipeline_id AND e.enabled) AS entities,
           lr.run_id AS last_run_id, lr.status AS last_status, lr.return_code AS last_return_code,
           lr.started_at AS last_started_at, lr.ended_at AS last_ended_at,
           lo.run_id AS last_success_run_id, lo.ended_at AS last_success_at,
           coalesce(w.runs, 0) AS runs_in_window, coalesce(w.failed, 0) AS failed_in_window
    FROM ctl.pipeline AS p
    LEFT JOIN last_run AS lr ON lr.pipeline_id = p.pipeline_id
    LEFT JOIN last_ok AS lo ON lo.pipeline_id = p.pipeline_id
    LEFT JOIN win AS w ON w.pipeline_id = p.pipeline_id
    WHERE (%(pipeline_id)s::text IS NULL OR p.pipeline_id = %(pipeline_id)s)
      AND (%(status)s::text IS NULL OR lr.status = %(status)s)
)"""

PIPELINES_STATUS_SQL = (
    _PIPELINES_STATUS_WITH
    + """
SELECT pipeline_id, version, enabled, entities, last_run_id, last_status, last_return_code,
       last_started_at, last_ended_at, last_success_run_id, last_success_at, runs_in_window,
       failed_in_window
FROM result
ORDER BY pipeline_id"""
    + _LIMIT
)
PIPELINES_STATUS_AS_OF_SQL = (
    _PIPELINES_STATUS_WITH
    + """,
scope AS (
    SELECT last_run_id AS run_id FROM result
    UNION SELECT last_success_run_id FROM result
    UNION SELECT r.run_id FROM runs AS r JOIN result AS x ON x.pipeline_id = r.pipeline_id
          WHERE r.started_at >= %(since)s AND r.started_at <= %(until)s
)"""
    + _CTL_AS_OF
)

_RUN_LIST_WITH = f"""
WITH result AS ({_RUNS}{_RUN_WINDOW}{_RUN_STATUS}{_RUN_ENTITY}
)"""
RUN_LIST_SQL = (
    _RUN_LIST_WITH
    + f"""
SELECT run_id, pipeline_id, status, return_code, started_at, ended_at,
       {_seconds("ended_at", "started_at")} AS duration_s,
       rows_read, rows_written, rows_quarantined
FROM result
ORDER BY started_at DESC, run_id DESC"""
    + _LIMIT
)
RUN_LIST_AS_OF_SQL = _RUN_LIST_WITH + ",\nscope AS (SELECT run_id FROM result)" + _CTL_AS_OF

_RUN_SUMMARY_WITH = f"""
WITH runs AS ({_RUNS}{_RUN_WINDOW}{_RUN_STATUS}{_RUN_ENTITY}
)"""
RUN_SUMMARY_SQL = (
    _RUN_SUMMARY_WITH
    + f"""
SELECT pipeline_id, status, count(*) AS runs,
       sum(rows_read)::bigint AS rows_read,
       sum(rows_written)::bigint AS rows_written,
       sum(rows_quarantined)::bigint AS rows_quarantined,
       round(sum(extract(epoch FROM ended_at - started_at)), 3)::float8 AS total_duration_s,
       round(avg(extract(epoch FROM ended_at - started_at)), 3)::float8 AS avg_duration_s,
       {_seconds("max(ended_at - started_at)", "interval '0'")} AS max_duration_s,
       min(started_at) AS first_started_at,
       max(started_at) AS last_started_at
FROM runs
GROUP BY pipeline_id, status
ORDER BY pipeline_id, status"""
    + _LIMIT
)
RUN_SUMMARY_AS_OF_SQL = _RUN_SUMMARY_WITH + ",\nscope AS (SELECT run_id FROM runs)" + _CTL_AS_OF

_FAILED_STEPS_WITH = f"""
WITH runs AS ({_RUNS}{_RUN_WINDOW}{_RUN_STATUS}
),
result AS (
    SELECT s.run_id, r.pipeline_id, r.status AS run_status, s.step_no, s.step, s.entity,
           s.return_code, s.message, s.started_at, s.ended_at
    FROM runs AS r
    JOIN ctl.step_log AS s ON s.run_id = r.run_id
    WHERE s.status = 'failed'
      AND (%(entity)s::text IS NULL OR s.entity = %(entity)s)
)"""
FAILED_STEPS_SQL = (
    _FAILED_STEPS_WITH
    + """
SELECT run_id, pipeline_id, run_status, step_no, step, entity, return_code, message, started_at,
       ended_at
FROM result
ORDER BY started_at DESC, run_id DESC, step_no DESC"""
    + _LIMIT
)
FAILED_STEPS_AS_OF_SQL = _FAILED_STEPS_WITH + ",\nscope AS (SELECT run_id FROM result)" + _CTL_AS_OF

_STEP_DURATIONS_WITH = f"""
WITH runs AS ({_RUNS}{_RUN_WINDOW}
),
result AS (
    SELECT s.run_id, r.pipeline_id, s.step_no, s.step, s.entity, s.status, s.started_at,
           s.ended_at,
           {_seconds("s.ended_at", "s.started_at")} AS duration_s,
           {_seconds("r.ended_at", "r.started_at")} AS run_duration_s
    FROM runs AS r
    JOIN ctl.step_log AS s ON s.run_id = r.run_id
    WHERE (%(entity)s::text IS NULL OR s.entity = %(entity)s)
      AND (%(status)s::text IS NULL OR s.status = %(status)s)
)"""
STEP_DURATIONS_SQL = (
    _STEP_DURATIONS_WITH
    + """
SELECT run_id, pipeline_id, step_no, step, entity, status, started_at, ended_at, duration_s,
       run_duration_s
FROM result
ORDER BY run_id DESC, step_no"""
    + _LIMIT
)
STEP_DURATIONS_AS_OF_SQL = (
    _STEP_DURATIONS_WITH + ",\nscope AS (SELECT run_id FROM result)" + _CTL_AS_OF
)

_FRESHNESS_WITH = f"""
WITH runs AS ({_RUNS}
      AND r.status = 'succeeded'
),
loads AS (
    SELECT DISTINCT ON (r.pipeline_id, s.entity) r.pipeline_id, s.entity, r.run_id, r.ended_at
    FROM runs AS r
    JOIN ctl.step_log AS s ON s.run_id = r.run_id
    WHERE s.status = 'succeeded' AND s.entity IS NOT NULL
      AND (starts_with(s.step, 'extract') OR starts_with(s.step, 'silver'))
    ORDER BY r.pipeline_id, s.entity, r.started_at DESC, r.run_id DESC
),
result AS (
    SELECT e.pipeline_id, e.entity, e.load_type,
           CASE WHEN %(as_of)s::timestamptz IS NULL OR w.updated_at <= %(as_of)s
                THEN w.last_value END AS last_value,
           CASE WHEN %(as_of)s::timestamptz IS NULL OR w.updated_at <= %(as_of)s
                THEN w.updated_at END AS watermark_updated_at,
           CASE WHEN %(as_of)s::timestamptz IS NULL OR w.updated_at <= %(as_of)s
                THEN w.last_run_id END AS watermark_run_id,
           l.run_id AS last_success_run_id, l.ended_at AS last_success_at
    FROM ctl.pipeline_entity AS e
    LEFT JOIN ctl.watermark AS w ON w.pipeline_id = e.pipeline_id AND w.entity = e.entity
    LEFT JOIN loads AS l ON l.pipeline_id = e.pipeline_id AND l.entity = e.entity
    WHERE e.enabled
      AND (%(pipeline_id)s::text IS NULL OR e.pipeline_id = %(pipeline_id)s)
      AND (%(entity)s::text IS NULL OR e.entity = %(entity)s)
)"""
FRESHNESS_SQL = (
    _FRESHNESS_WITH
    + """
SELECT pipeline_id, entity, load_type, last_value, watermark_updated_at, last_success_run_id,
       last_success_at
FROM result
ORDER BY last_success_at ASC NULLS FIRST, pipeline_id, entity"""
    + _LIMIT
)
FRESHNESS_AS_OF_SQL = (
    _FRESHNESS_WITH
    + """,
scope AS (
    SELECT last_success_run_id AS run_id FROM result
    UNION SELECT watermark_run_id FROM result
)"""
    + _CTL_AS_OF
)

_RECONCILIATION_WITH = f"""
WITH runs AS ({_RUNS}{_RUN_WINDOW}{_RUN_STATUS}
),
result AS (
    SELECT c.run_id, r.pipeline_id, c.entity, c.layer, c.row_count, c.amount_total,
           c.matches_source, c.checked_at
    FROM runs AS r
    JOIN ctl.reconciliation AS c ON c.run_id = r.run_id
    WHERE (%(entity)s::text IS NULL OR c.entity = %(entity)s)
      AND (NOT %(mismatches_only)s OR c.matches_source IS FALSE)
)"""
RECONCILIATION_SQL = (
    _RECONCILIATION_WITH
    + """
SELECT run_id, pipeline_id, entity, layer, row_count, amount_total, matches_source, checked_at
FROM result
ORDER BY (matches_source IS FALSE) DESC, checked_at DESC, run_id DESC, entity, layer"""
    + _LIMIT
)
RECONCILIATION_AS_OF_SQL = (
    _RECONCILIATION_WITH + ",\nscope AS (SELECT run_id FROM result)" + _CTL_AS_OF
)

_OBSERVATION_WITH = f"""
WITH runs AS ({_RUNS}{_RUN_WINDOW}{_RUN_STATUS}
),
result AS (
    SELECT o.run_id, r.pipeline_id, o.entity, o.metric, o.value, o.expected_low,
           o.expected_high, o.observed_at
    FROM runs AS r
    JOIN ctl.observation AS o ON o.run_id = r.run_id
    WHERE o.breached
      AND (%(entity)s::text IS NULL OR o.entity = %(entity)s)
      AND (%(metric)s::text IS NULL OR o.metric = %(metric)s)
)"""
OBSERVATION_BREACHES_SQL = (
    _OBSERVATION_WITH
    + """
SELECT run_id, pipeline_id, entity, metric, value, expected_low, expected_high, observed_at
FROM result
ORDER BY observed_at DESC, run_id DESC, entity, metric"""
    + _LIMIT
)
OBSERVATION_BREACHES_AS_OF_SQL = (
    _OBSERVATION_WITH + ",\nscope AS (SELECT run_id FROM result)" + _CTL_AS_OF
)

_MATCH_METRICS_WITH = f"""
WITH runs AS ({_RUNS}{_RUN_WINDOW}{_RUN_STATUS}
),
result AS (
    SELECT m.run_id, r.pipeline_id, r.status AS run_status, r.started_at, r.ended_at, m.metric,
           m.value, m.previous_value, m.breached
    FROM runs AS r
    JOIN ctl.match_metrics AS m ON m.run_id = r.run_id
    WHERE (%(metric)s::text IS NULL OR m.metric = %(metric)s)
      AND (NOT %(breached_only)s OR m.breached)
)"""
MATCH_METRICS_SQL = (
    _MATCH_METRICS_WITH
    + """
SELECT run_id, pipeline_id, run_status, started_at, ended_at, metric, value, previous_value,
       breached
FROM result
ORDER BY started_at DESC, run_id DESC, metric"""
    + _LIMIT
)
MATCH_METRICS_AS_OF_SQL = (
    _MATCH_METRICS_WITH + ",\nscope AS (SELECT run_id FROM result)" + _CTL_AS_OF
)


# --- gold queries ------------------------------------------------------------------------------

_ACCOUNT_MONTH_WITH = f"""
WITH scope AS (
    SELECT g.*, {_MONTH_BUSINESS} AS business
    FROM gold.agg_account_month AS g
    WHERE {_GOLD_AS_OF_FILTER}{_MONTH_WINDOW}
)"""
ACCOUNT_MONTH_SQL = (
    _ACCOUNT_MONTH_WITH
    + """
SELECT month_start, count(*) AS accounts,
       sum(closing_balance_aed) AS closing_balance_aed,
       sum(avg_daily_balance_aed) AS avg_daily_balance_aed,
       sum(credits_aed) AS credits_aed,
       sum(debits_aed) AS debits_aed,
       sum(transaction_count)::bigint AS transaction_count
FROM scope
GROUP BY month_start
ORDER BY month_start DESC"""
    + _LIMIT
)
ACCOUNT_MONTH_AS_OF_SQL = _ACCOUNT_MONTH_WITH + _GOLD_AS_OF

_COMPLAINT_MONTH_WITH = f"""
WITH scope AS (
    SELECT g.*, {_MONTH_BUSINESS} AS business
    FROM gold.agg_complaint_month AS g
    WHERE {_GOLD_AS_OF_FILTER}{_MONTH_WINDOW}
      AND (%(product)s::text IS NULL OR g.product = %(product)s)
)"""
COMPLAINT_MONTH_SQL = (
    _COMPLAINT_MONTH_WITH
    + """
SELECT product, month_start, sum(complaint_count)::bigint AS complaints,
       round(sum(timely_pct * complaint_count) FILTER (WHERE timely_pct IS NOT NULL)
             / NULLIF(sum(complaint_count) FILTER (WHERE timely_pct IS NOT NULL), 0), 2)
           AS timely_pct,
       sum(disputed_count)::bigint AS disputed_count,
       sum(with_narrative_count)::bigint AS with_narrative_count
FROM scope
GROUP BY product, month_start
ORDER BY month_start DESC, complaints DESC, product"""
    + _LIMIT
)
COMPLAINT_MONTH_AS_OF_SQL = _COMPLAINT_MONTH_WITH + _GOLD_AS_OF

_BANK_QUARTER_WITH = """
WITH quarters AS (
    SELECT g.*, to_date(g.quarter_end_date_sk::text, 'YYYYMMDD') AS quarter_end
    FROM gold.bank_quarter AS g
    WHERE (%(as_of)s::timestamptz IS NULL OR g._updated_at <= %(as_of)s)
      AND (%(cert)s::integer IS NULL OR g.cert = %(cert)s)
      AND (%(quarter)s::text IS NULL OR g.quarter = %(quarter)s)
),
scope AS (
    SELECT q.*, q.quarter_end::timestamp AT TIME ZONE 'UTC' AS business
    FROM quarters AS q
    WHERE (%(since)s::timestamptz IS NULL
           OR q.quarter_end >= (%(since)s::timestamptz AT TIME ZONE 'UTC')::date)
      AND (%(until)s::timestamptz IS NULL
           OR date_trunc('quarter', q.quarter_end)::date
              <= (%(until)s::timestamptz AT TIME ZONE 'UTC')::date)
)"""
BANK_QUARTER_SQL = (
    _BANK_QUARTER_WITH
    + """
SELECT quarter::text AS quarter, bank_name, cert, assets_aed, deposits_aed, net_income_aed,
       assets_qoq_change_pct
FROM scope
ORDER BY quarter_end DESC, assets_aed DESC NULLS LAST, cert"""
    + _LIMIT
)
BANK_QUARTER_AS_OF_SQL = _BANK_QUARTER_WITH + _GOLD_AS_OF

_DUBAI_MORTGAGE_WITH = f"""
WITH scope AS (
    SELECT g.*, {_MONTH_BUSINESS} AS business
    FROM gold.agg_dubai_mortgage_month AS g
    WHERE {_GOLD_AS_OF_FILTER}{_MONTH_WINDOW}
      AND (%(area_name)s::text IS NULL OR g.area_name = %(area_name)s)
)"""
DUBAI_MORTGAGE_MONTH_SQL = (
    _DUBAI_MORTGAGE_WITH
    + """
SELECT area_name, month_start, mortgage_count, mortgage_value_aed, avg_mortgage_value_aed,
       sales_count, mortgage_to_sales_ratio
FROM scope
ORDER BY month_start DESC, mortgage_value_aed DESC, area_name"""
    + _LIMIT
)
DUBAI_MORTGAGE_MONTH_AS_OF_SQL = _DUBAI_MORTGAGE_WITH + _GOLD_AS_OF


# --- quarantine (dynamic) ----------------------------------------------------------------------

#: One engine-layout quarantine table, one row per (quarantined row, failed rule).
QUARANTINE_BY_RULE_PART = """
    SELECT {pipeline_id} AS pipeline_id, {entity} AS entity, q.run_id, q.quarantined_at,
           unnest(q.failed_rules) AS rule
    FROM {table} AS q
    WHERE q.quarantined_at >= %(since)s AND q.quarantined_at <= %(until)s
      AND (%(as_of)s::timestamptz IS NULL OR q.quarantined_at <= %(as_of)s)
      AND (%(status)s::text IS NULL OR q.status = %(status)s)"""
_QUARANTINE_BY_RULE_WITH = """
WITH qrows AS ({parts}
)"""
QUARANTINE_BY_RULE_SQL = (
    _QUARANTINE_BY_RULE_WITH
    + """
SELECT pipeline_id, entity, rule, (quarantined_at AT TIME ZONE 'UTC')::date AS day,
       count(*) AS rows
FROM qrows
GROUP BY pipeline_id, entity, rule, day
ORDER BY day DESC, pipeline_id, entity, rows DESC, rule"""
    + _LIMIT
)
QUARANTINE_BY_RULE_AS_OF_SQL = (
    _QUARANTINE_BY_RULE_WITH + ",\nscope AS (SELECT DISTINCT run_id FROM qrows)" + _CTL_AS_OF
)
#: Shape of the query when no quarantine table can be read (hashed, never run).
_QUARANTINE_EMPTY_PART = (
    "SELECT NULL::text AS pipeline_id, NULL::text AS entity, NULL::bigint AS run_id,"
    " NULL::timestamptz AS quarantined_at, NULL::text AS rule WHERE false"
)

_QUARANTINE_SAMPLE_WITH = """
WITH result AS (
    SELECT {pipeline_id} AS pipeline_id, {entity} AS entity, {quarantine_id} AS quarantine_id,
           q.{run} AS run_id, q.rule_id, {failed_rules} AS failed_rules, q.status,
           q.{at} AS quarantined_at, q.resolved_run_id, q.reason,
           to_jsonb(q) - ARRAY[{bookkeeping}]::text[] AS row_data
    FROM {table} AS q
    WHERE (%(as_of)s::timestamptz IS NULL OR q.{at} <= %(as_of)s)
      AND (%(since)s::timestamptz IS NULL OR q.{at} >= %(since)s)
      AND (%(until)s::timestamptz IS NULL OR q.{at} <= %(until)s)
      AND (%(status)s::text IS NULL OR q.status = %(status)s)
)"""
QUARANTINE_SAMPLE_SQL = (
    _QUARANTINE_SAMPLE_WITH
    + """
SELECT pipeline_id, entity, quarantine_id, run_id, rule_id, failed_rules, status, quarantined_at,
       resolved_run_id, reason, row_data
FROM result
ORDER BY quarantined_at DESC, quarantine_id DESC NULLS LAST"""
    + _LIMIT
)
QUARANTINE_SAMPLE_AS_OF_SQL = (
    _QUARANTINE_SAMPLE_WITH + ",\nscope AS (SELECT run_id FROM result)" + _CTL_AS_OF
)


def _quarantine_tables(
    conn: psycopg.Connection[Any], pipeline_id: str | None, entity: str | None
) -> list[tuple[str, str, str, bool]]:
    """``(pipeline_id, entity, table, exists)`` of every configured quarantine table."""
    rows = conn.execute(
        "SELECT pipeline_id, entity, quarantine_table,"
        " to_regclass(quarantine_table) IS NOT NULL FROM ctl.pipeline_entity"
        " WHERE quarantine_table IS NOT NULL"
        " AND (%(pid)s::text IS NULL OR pipeline_id = %(pid)s)"
        " AND (%(ent)s::text IS NULL OR entity = %(ent)s)"
        " ORDER BY pipeline_id, entity",
        {"pid": pipeline_id, "ent": entity},
    ).fetchall()
    return [(str(r[0]), str(r[1]), str(r[2]), bool(r[3])) for r in rows]


def _build_quarantine_by_rule(conn: psycopg.Connection[Any], params: QueryParams) -> Plan:
    """One ``UNION ALL`` part per existing engine-layout table; API-layout tables are skipped
    (they keep only the first rule a row broke, not ``failed_rules``)."""
    tables = _quarantine_tables(conn, params.pipeline_id, params.entity)
    parts = [
        psql.SQL(QUARANTINE_BY_RULE_PART).format(
            pipeline_id=psql.Literal(pid), entity=psql.Literal(ent), table=qualified(table)
        )
        for pid, ent, table, exists in tables
        if exists and is_engine_layout(conn, table)
    ]
    missing: tuple[str, ...] = ()
    if not parts:
        missing = tuple(table for _, _, table, exists in tables if not exists)
        parts = [psql.Composed([psql.SQL(_QUARANTINE_EMPTY_PART)])]
    joined = psql.SQL("\n    UNION ALL").join(parts)
    return Plan(
        psql.SQL(QUARANTINE_BY_RULE_SQL).format(parts=joined),
        psql.SQL(QUARANTINE_BY_RULE_AS_OF_SQL).format(parts=joined),
        missing=missing,
    )


def _build_quarantine_sample(conn: psycopg.Connection[Any], params: QueryParams) -> Plan:
    """The one quarantine table of ``pipeline_id`` + ``entity``, either layout."""
    tables = _quarantine_tables(conn, params.pipeline_id, params.entity)
    if not tables or not tables[0][3]:
        table = tables[0][2] if tables else f"quarantine.{params.entity}"
        empty = psql.SQL(QUARANTINE_SAMPLE_SQL).format(
            pipeline_id=psql.Literal(params.pipeline_id),
            entity=psql.Literal(params.entity),
            quarantine_id=psql.SQL("NULL::bigint"),
            run=psql.Identifier("run_id"),
            failed_rules=psql.SQL("NULL::text[]"),
            at=psql.Identifier("quarantined_at"),
            bookkeeping=psql.SQL("NULL"),
            table=qualified(table),
        )
        return Plan(empty, empty, missing=(table,) if tables else (), skip=not tables)
    pid, ent, table, _ = tables[0]
    lay = layout(conn, table)
    cols = {
        str(r[0])
        for r in conn.execute(
            "SELECT attname FROM pg_attribute WHERE attrelid = to_regclass(%s)"
            " AND attnum > 0 AND NOT attisdropped",
            (table,),
        ).fetchall()
    }
    bookkeeping = (QUARANTINE_NAMES | API_QUARANTINE_NAMES) & cols
    fmt = {
        "pipeline_id": psql.Literal(pid),
        "entity": psql.Literal(ent),
        "quarantine_id": lay.id_expr,
        "run": lay.run_col,
        "failed_rules": lay.rules_expr,
        "at": lay.at_col,
        "bookkeeping": psql.SQL(", ").join(psql.Literal(c) for c in sorted(bookkeeping)),
        "table": qualified(table),
    }
    return Plan(
        psql.SQL(QUARANTINE_SAMPLE_SQL).format(**fmt),
        psql.SQL(QUARANTINE_SAMPLE_AS_OF_SQL).format(**fmt),
        pii=((pid, ent),),
    )


# --- the registry ------------------------------------------------------------------------------

_ENTRIES: tuple[CatalogQuery, ...] = (
    CatalogQuery(
        name="pipelines_status",
        description=(
            "Where each pipeline stands: its latest run (status, return code, times), its latest"
            " succeeded run, and how many runs started and failed in the window. One row per"
            " pipeline in ctl.pipeline. status filters on the latest run's status; entity is"
            " ignored." + _RUN_WINDOW_NOTE + _HISTORY_RUNS
        ),
        grain="one row per pipeline",
        columns=(
            "pipeline_id",
            "version",
            "enabled",
            "entities",
            "last_run_id",
            "last_status",
            "last_return_code",
            "last_started_at",
            "last_ended_at",
            "last_success_run_id",
            "last_success_at",
            "runs_in_window",
            "failed_in_window",
        ),
        sources=("ctl.pipeline", "ctl.pipeline_entity", "ctl.run", "src.replay_clock"),
        params_model=PipelinesStatusParams,
        sql=PIPELINES_STATUS_SQL,
        as_of_sql=PIPELINES_STATUS_AS_OF_SQL,
        window="runs",
    ),
    CatalogQuery(
        name="run_list",
        description=(
            "The runs themselves: status, return code (0 ok, 1 warnings, 2 nothing to do,"
            " 3-4 failed), start and end, duration in seconds and rows read, written and"
            " quarantined. One row per run, newest first. Filters: pipeline_id, status, entity"
            " (runs with a step on that entity)." + _RUN_WINDOW_NOTE + _HISTORY_RUNS
        ),
        grain="one row per run",
        columns=(
            "run_id",
            "pipeline_id",
            "status",
            "return_code",
            "started_at",
            "ended_at",
            "duration_s",
            "rows_read",
            "rows_written",
            "rows_quarantined",
        ),
        sources=("ctl.run", "ctl.step_log", "src.replay_clock"),
        params_model=RunParams,
        sql=RUN_LIST_SQL,
        as_of_sql=RUN_LIST_AS_OF_SQL,
        window="runs",
    ),
    CatalogQuery(
        name="run_summary",
        description=(
            "How many runs each pipeline had per status, with total rows read, written and"
            " quarantined and total, average and longest duration in seconds. One row per"
            " pipeline and run status. Filters: pipeline_id, status, entity (runs with a step"
            " on that entity)." + _RUN_WINDOW_NOTE + _HISTORY_RUNS
        ),
        grain="one row per pipeline per run status",
        columns=(
            "pipeline_id",
            "status",
            "runs",
            "rows_read",
            "rows_written",
            "rows_quarantined",
            "total_duration_s",
            "avg_duration_s",
            "max_duration_s",
            "first_started_at",
            "last_started_at",
        ),
        sources=("ctl.run", "ctl.step_log", "src.replay_clock"),
        params_model=RunParams,
        sql=RUN_SUMMARY_SQL,
        as_of_sql=RUN_SUMMARY_AS_OF_SQL,
        window="runs",
    ),
    CatalogQuery(
        name="failed_steps",
        description=(
            "Steps that failed and why: step name, entity, return code and the engine's error"
            " message, with the run's final status (a run can fail a step and succeed when"
            " resumed). One row per failed step, newest first. Filters: pipeline_id, entity,"
            " status (of the run)." + _RUN_WINDOW_NOTE + _HISTORY_RUNS
        ),
        grain="one row per failed step",
        columns=(
            "run_id",
            "pipeline_id",
            "run_status",
            "step_no",
            "step",
            "entity",
            "return_code",
            "message",
            "started_at",
            "ended_at",
        ),
        sources=("ctl.run", "ctl.step_log", "src.replay_clock"),
        params_model=RunParams,
        sql=FAILED_STEPS_SQL,
        as_of_sql=FAILED_STEPS_AS_OF_SQL,
        window="runs",
    ),
    CatalogQuery(
        name="step_durations",
        description=(
            "How long each step of each run took, in seconds, next to the whole run's duration"
            " (to see which step dominates). One row per run and step, newest run first."
            " Filters: pipeline_id, entity (of the step), status (of the step)."
            + _RUN_WINDOW_NOTE
            + _HISTORY_RUNS
        ),
        grain="one row per run per step",
        columns=(
            "run_id",
            "pipeline_id",
            "step_no",
            "step",
            "entity",
            "status",
            "started_at",
            "ended_at",
            "duration_s",
            "run_duration_s",
        ),
        sources=("ctl.run", "ctl.step_log", "src.replay_clock"),
        params_model=StepParams,
        sql=STEP_DURATIONS_SQL,
        as_of_sql=STEP_DURATIONS_AS_OF_SQL,
        window="runs",
    ),
    CatalogQuery(
        name="quarantine_by_rule",
        description=(
            "How many rows the quality rules set aside, per rule and per day the rows were"
            " quarantined (UTC). One row per pipeline, entity, rule and day. A row that broke"
            " several rules counts once under each, so rules do not add up to a row total."
            " Reads the engine-layout quarantine tables listed in ctl.pipeline_entity (P1);"
            " API-layout tables (P2) are not read. Filters: pipeline_id, entity, status (open,"
            " resolved, discarded). Window: quarantined_at in [since, until], default the 7 days"
            " before until (as_of or now). Status is updated in place: with as_of, rows"
            " quarantined later are hidden but a row resolved later shows its current status."
        ),
        grain="one row per pipeline per entity per rule per day",
        columns=("pipeline_id", "entity", "rule", "day", "rows"),
        sources=("ctl.pipeline_entity", "quarantine.*", "ctl.run", "src.replay_clock"),
        params_model=QuarantineParams,
        sql=QUARANTINE_BY_RULE_SQL,
        as_of_sql=QUARANTINE_BY_RULE_AS_OF_SQL,
        window="runs",
        builder=_build_quarantine_by_rule,
        templates=(QUARANTINE_BY_RULE_PART, _QUARANTINE_EMPTY_PART),
    ),
    CatalogQuery(
        name="quarantine_sample",
        description=(
            "The quarantined rows themselves for one pipeline_id and entity (both required):"
            " rule, every failed rule, reason, status, run and the row's data as JSON, PII"
            " masked. One row per quarantined row, newest first (default limit 50). Filters:"
            " status (open, resolved, discarded); since/until on quarantined_at only when given."
            " Status is updated in place (see quarantine_by_rule)."
        ),
        grain="one row per quarantined row",
        columns=(
            "pipeline_id",
            "entity",
            "quarantine_id",
            "run_id",
            "rule_id",
            "failed_rules",
            "status",
            "quarantined_at",
            "resolved_run_id",
            "reason",
            "row_data",
        ),
        sources=("ctl.pipeline_entity", "ctl.column_map", "quarantine.*", "src.replay_clock"),
        params_model=QuarantineSampleParams,
        sql=QUARANTINE_SAMPLE_SQL,
        as_of_sql=QUARANTINE_SAMPLE_AS_OF_SQL,
        window="explicit",
        builder=_build_quarantine_sample,
    ),
    CatalogQuery(
        name="freshness",
        description=(
            "How current each entity is: its load type, watermark value and when the watermark"
            " last moved, and its last succeeded run that extracted or merged it (id and end"
            " time). One row per enabled pipeline entity, stalest first. Filters: pipeline_id,"
            " entity; no window. The watermark is overwritten in place: with as_of, a watermark"
            " that moved after as_of shows null (its value at as_of was not kept)."
        ),
        grain="one row per pipeline per entity",
        columns=(
            "pipeline_id",
            "entity",
            "load_type",
            "last_value",
            "watermark_updated_at",
            "last_success_run_id",
            "last_success_at",
        ),
        sources=(
            "ctl.pipeline_entity",
            "ctl.watermark",
            "ctl.run",
            "ctl.step_log",
            "src.replay_clock",
        ),
        params_model=FreshnessParams,
        sql=FRESHNESS_SQL,
        as_of_sql=FRESHNESS_AS_OF_SQL,
        window="none",
    ),
    CatalogQuery(
        name="reconciliation",
        description=(
            "Row-count (and amount) checks between layers (src, bronze, quarantine, silver,"
            " gold): the count per layer and whether it matched the source. One row per run,"
            " entity and layer; mismatches first, then newest. Filters: pipeline_id, entity,"
            " status (of the run), mismatches_only." + _RUN_WINDOW_NOTE + _HISTORY_RUNS
        ),
        grain="one row per run per entity per layer",
        columns=(
            "run_id",
            "pipeline_id",
            "entity",
            "layer",
            "row_count",
            "amount_total",
            "matches_source",
            "checked_at",
        ),
        sources=("ctl.run", "ctl.reconciliation", "src.replay_clock"),
        params_model=ReconciliationParams,
        sql=RECONCILIATION_SQL,
        as_of_sql=RECONCILIATION_AS_OF_SQL,
        window="runs",
    ),
    CatalogQuery(
        name="observation_breaches",
        description=(
            "Observations outside their expected band (volume, p50/p95 amounts, ...): the value"
            " and the expected low and high. One row per run, entity and metric, newest first."
            " Filters: pipeline_id, entity, metric, status (of the run)."
            + _RUN_WINDOW_NOTE
            + _HISTORY_RUNS
        ),
        grain="one row per run per entity per breached metric",
        columns=(
            "run_id",
            "pipeline_id",
            "entity",
            "metric",
            "value",
            "expected_low",
            "expected_high",
            "observed_at",
        ),
        sources=("ctl.run", "ctl.observation", "src.replay_clock"),
        params_model=ObservationParams,
        sql=OBSERVATION_BREACHES_SQL,
        as_of_sql=OBSERVATION_BREACHES_AS_OF_SQL,
        window="runs",
    ),
    CatalogQuery(
        name="account_month",
        description=(
            "P1 core-banking totals per month over all accounts (never per account): accounts,"
            " closing balance, average daily balance, credits and debits in AED and the number"
            " of transactions. One row per month, newest first. business_as_of is the latest"
            " month start." + _BUSINESS_WINDOW_NOTE + _HISTORY_GOLD
        ),
        grain="one row per month",
        columns=(
            "month_start",
            "accounts",
            "closing_balance_aed",
            "avg_daily_balance_aed",
            "credits_aed",
            "debits_aed",
            "transaction_count",
        ),
        sources=("gold.agg_account_month",),
        params_model=GoldParams,
        sql=ACCOUNT_MONTH_SQL,
        as_of_sql=ACCOUNT_MONTH_AS_OF_SQL,
        window="explicit",
        required=("gold.agg_account_month",),
    ),
    CatalogQuery(
        name="complaint_month",
        description=(
            "P2 CFPB complaints per product and month, over all companies: complaints, timely"
            " response percentage (weighted by complaints across companies), disputed and"
            " with-narrative counts. One row per product and month, newest first. Filter:"
            " product." + _BUSINESS_WINDOW_NOTE + _HISTORY_GOLD
        ),
        grain="one row per product per month",
        columns=(
            "product",
            "month_start",
            "complaints",
            "timely_pct",
            "disputed_count",
            "with_narrative_count",
        ),
        sources=("gold.agg_complaint_month",),
        params_model=ComplaintParams,
        sql=COMPLAINT_MONTH_SQL,
        as_of_sql=COMPLAINT_MONTH_AS_OF_SQL,
        window="explicit",
        required=("gold.agg_complaint_month",),
    ),
    CatalogQuery(
        name="bank_quarter",
        description=(
            "P2 FDIC banks per quarter: assets, deposits and net income in AED and the"
            " quarter-on-quarter change in assets (percent; null for a bank's first quarter)."
            " One row per bank and quarter, newest quarter first, largest banks first. Filters:"
            " cert, quarter (2024Q1). business_as_of is the latest quarter end."
            + _BUSINESS_WINDOW_NOTE
            + _HISTORY_GOLD
        ),
        grain="one row per bank per quarter",
        columns=(
            "quarter",
            "bank_name",
            "cert",
            "assets_aed",
            "deposits_aed",
            "net_income_aed",
            "assets_qoq_change_pct",
        ),
        sources=("gold.bank_quarter",),
        params_model=BankQuarterParams,
        sql=BANK_QUARTER_SQL,
        as_of_sql=BANK_QUARTER_AS_OF_SQL,
        window="explicit",
        required=("gold.bank_quarter",),
    ),
    CatalogQuery(
        name="dubai_mortgage_month",
        description=(
            "P2 Dubai Land Department mortgages and sales per area and month: mortgage count and"
            " value in AED, average mortgage, sales count and the mortgage-to-sales ratio. One"
            " row per area and month, newest first. Filter: area_name."
            + _BUSINESS_WINDOW_NOTE
            + _HISTORY_GOLD
        ),
        grain="one row per area per month",
        columns=(
            "area_name",
            "month_start",
            "mortgage_count",
            "mortgage_value_aed",
            "avg_mortgage_value_aed",
            "sales_count",
            "mortgage_to_sales_ratio",
        ),
        sources=("gold.agg_dubai_mortgage_month",),
        params_model=MortgageParams,
        sql=DUBAI_MORTGAGE_MONTH_SQL,
        as_of_sql=DUBAI_MORTGAGE_MONTH_AS_OF_SQL,
        window="explicit",
        required=("gold.agg_dubai_mortgage_month",),
    ),
    CatalogQuery(
        name="match_metrics",
        description=(
            "P5 counterparty matching quality per match run: each metric (candidate_pairs,"
            " match_rate:<source>, precision, ...) with the previous run's value and whether it"
            " left its band. One row per match run and metric, newest run first. Filters:"
            " pipeline_id, metric, breached_only, status (of the run)."
            + _RUN_WINDOW_NOTE
            + _HISTORY_RUNS
        ),
        grain="one row per match run per metric",
        columns=(
            "run_id",
            "pipeline_id",
            "run_status",
            "started_at",
            "ended_at",
            "metric",
            "value",
            "previous_value",
            "breached",
        ),
        sources=("ctl.match_metrics", "ctl.run", "src.replay_clock"),
        params_model=MatchMetricsParams,
        sql=MATCH_METRICS_SQL,
        as_of_sql=MATCH_METRICS_AS_OF_SQL,
        window="runs",
        required=("ctl.match_metrics",),
    ),
)

QUERIES: Mapping[str, CatalogQuery] = {q.name: q for q in _ENTRIES}


def get_query(name: str) -> CatalogQuery:
    """The catalog entry called ``name``; :class:`UnknownQuery` if there is none."""
    try:
        return QUERIES[name]
    except KeyError:
        raise UnknownQuery(f"unknown query {name!r}; known: {', '.join(QUERIES)}") from None


def catalog() -> Sequence[QuerySpec]:
    """Every query's public spec, in catalog order (what the planner and the API list)."""
    return [q.spec for q in _ENTRIES]
