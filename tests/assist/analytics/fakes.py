"""Hand-made query results and a fake QueryRunner, shaped by the ASSIST-03 column contract."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from de_assist.types import AsOf, QueryResult, QuerySpec

NOW = datetime(2026, 12, 22, 9, 30, tzinfo=UTC)
DATA_AS_OF = datetime(2026, 12, 22, 2, 0, tzinfo=UTC)

#: Columns of the queries the recipes read (common.md, the contract with ASSIST-03).
QUERY_COLUMNS: dict[str, tuple[str, ...]] = {
    "run_list": (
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
    "step_durations": (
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
    "quarantine_by_rule": ("pipeline_id", "entity", "rule", "day", "rows"),
    "freshness": (
        "pipeline_id",
        "entity",
        "load_type",
        "last_value",
        "watermark_updated_at",
        "last_success_run_id",
        "last_success_at",
    ),
    "reconciliation": (
        "run_id",
        "pipeline_id",
        "entity",
        "layer",
        "row_count",
        "amount_total",
        "matches_source",
        "checked_at",
    ),
    "account_month": (
        "month_start",
        "accounts",
        "closing_balance_aed",
        "avg_daily_balance_aed",
        "credits_aed",
        "debits_aed",
        "transaction_count",
    ),
    "complaint_month": (
        "product",
        "month_start",
        "complaints",
        "timely_pct",
        "disputed_count",
        "with_narrative_count",
    ),
    "bank_quarter": (
        "quarter",
        "bank_name",
        "cert",
        "assets_aed",
        "deposits_aed",
        "net_income_aed",
        "assets_qoq_change_pct",
    ),
}


def result(
    name: str,
    rows: Sequence[Mapping[str, Any]] = (),
    *,
    params: Mapping[str, Any] | None = None,
    analysed_at: datetime = NOW,
    data_as_of: datetime | None = DATA_AS_OF,
    business_as_of: datetime | None = None,
    run_ids: Sequence[int] = (),
    truncated: bool = False,
    sql_sha256: str | None = None,
) -> QueryResult:
    """A QueryResult of ``name``; each row is a dict (missing columns are None)."""
    cols = QUERY_COLUMNS[name]
    unknown = {k for r in rows for k in r} - set(cols)
    assert not unknown, f"{name}: not in the contract: {unknown}"
    tuples = tuple(tuple(r.get(c) for c in cols) for r in rows)
    return QueryResult(
        name=name,
        params=dict(params or {}),
        columns=cols,
        rows=tuples,
        row_count=len(tuples),
        truncated=truncated,
        as_of=AsOf(
            analysed_at=analysed_at,
            data_as_of=data_as_of,
            business_as_of=business_as_of,
            run_ids=tuple(run_ids),
        ),
        sql_sha256=sql_sha256 or ("a" * 64),
    )


@dataclass
class FakeQueryRunner:
    """Returns the canned result per query name and records every call."""

    results: dict[str, QueryResult] = field(default_factory=dict)
    calls: list[tuple[str, dict[str, Any]]] = field(default_factory=list)
    fail: dict[str, Exception] = field(default_factory=dict)

    def catalog(self) -> Sequence[QuerySpec]:
        return [
            QuerySpec(name=n, description=n, params_schema={}, columns=c, sources=(), grain="")
            for n, c in QUERY_COLUMNS.items()
        ]

    def run(self, name: str, params: Mapping[str, Any]) -> QueryResult:
        self.calls.append((name, dict(params)))
        if name in self.fail:
            raise self.fail[name]
        if name not in self.results:
            return result(name, params=params, data_as_of=None)
        r = self.results[name]
        return QueryResult(
            name=r.name,
            params=dict(params),
            columns=r.columns,
            rows=r.rows,
            row_count=r.row_count,
            truncated=r.truncated,
            as_of=r.as_of,
            sql_sha256=r.sql_sha256,
            missing_sources=r.missing_sources,
        )
