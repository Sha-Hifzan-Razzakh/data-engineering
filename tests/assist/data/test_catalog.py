"""The query catalog without a database: SQL safety, params, specs, windows, JSON values."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from decimal import Decimal

import pytest

from de_assist.data import QUERIES, QueryParamsError, UnknownQuery, catalog, get_query
from de_assist.data.asof import as_of_from_row, business_time, resolve_window, utc
from de_assist.data.catalog import QueryParams
from de_assist.data.executor import CatalogQueryRunner, to_json_value, validate_params
from de_assist.data.masking import MASK, mask_rows, show_pii_from_env
from tests.assist.data.sqlcheck import assert_read_only_select

#: The query names and column lists the recipes PR (ASSIST-04) codes against (common brief).
CONTRACT = {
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
SPEC_42 = (
    "pipelines_status",
    "run_list",
    "run_summary",
    "failed_steps",
    "step_durations",
    "quarantine_by_rule",
    "quarantine_sample",
    "freshness",
    "reconciliation",
    "observation_breaches",
    "account_month",
    "complaint_month",
    "bank_quarter",
    "dubai_mortgage_month",
    "match_metrics",
)

# --- SQL safety ---------------------------------------------------------------------------------


@pytest.mark.parametrize("name", sorted(QUERIES))
def test_every_statement_is_one_read_only_select(name: str) -> None:
    entry = QUERIES[name]
    for text in entry.statements():
        assert_read_only_select(text, fragment=text in entry.templates)
    assert entry.sql.rstrip().endswith("LIMIT %(fetch_limit)s")


@pytest.mark.parametrize(
    "bad",
    [
        "SELECT 1; DROP TABLE ctl.run",
        "DELETE FROM ctl.run",
        "WITH x AS (DELETE FROM ctl.run RETURNING *) SELECT * FROM x",
        "SELECT * INTO t FROM ctl.run",
        "SELECT set_config('statement_timeout', '0', false)",
        "SELECT * FROM ctl.run FOR UPDATE",
    ],
)
def test_the_safety_check_refuses_writes(bad: str) -> None:
    with pytest.raises(AssertionError):
        assert_read_only_select(bad)


def test_keywords_inside_identifiers_and_literals_are_fine() -> None:
    assert_read_only_select("SELECT g._updated_at, 'DELETE' AS x, \"drop\" FROM gold.t AS g")


# --- the catalog --------------------------------------------------------------------------------


def test_the_catalog_has_the_spec_queries_in_order() -> None:
    assert tuple(QUERIES) == SPEC_42
    assert tuple(s.name for s in catalog()) == SPEC_42


@pytest.mark.parametrize("name", sorted(CONTRACT))
def test_columns_match_the_recipes_contract(name: str) -> None:
    assert QUERIES[name].columns == CONTRACT[name]


@pytest.mark.parametrize("spec", catalog(), ids=lambda s: s.name)
def test_specs_are_described_for_the_planner(spec: object) -> None:
    from de_assist.types import QuerySpec

    assert isinstance(spec, QuerySpec)
    assert len(spec.description) > 80
    assert "row per" in spec.description or "rows" in spec.description
    assert spec.grain.startswith("one row per")
    assert spec.columns and len(set(spec.columns)) == len(spec.columns)
    assert spec.sources
    schema = spec.params_schema
    assert schema["type"] == "object"
    for common in ("pipeline_id", "entity", "since", "until", "days", "as_of", "status", "limit"):
        assert common in schema["properties"], common
    assert schema.get("additionalProperties") is False


def test_params_schemas_are_valid_json_schema() -> None:
    jsonschema = pytest.importorskip("jsonschema")
    for spec in catalog():
        jsonschema.Draft202012Validator.check_schema(dict(spec.params_schema))


def test_history_caveats_are_in_the_descriptions() -> None:
    for name in ("run_list", "run_summary", "failed_steps", "step_durations", "reconciliation"):
        assert "updated in place" in QUERIES[name].description
    for name in ("account_month", "complaint_month", "bank_quarter", "dubai_mortgage_month"):
        assert "overwritten in place" in QUERIES[name].description
    assert "overwritten in place" in QUERIES["freshness"].description
    assert "never per account" in QUERIES["account_month"].description


def test_unknown_query() -> None:
    with pytest.raises(UnknownQuery, match="no_such"):
        get_query("no_such")
    with pytest.raises(UnknownQuery):
        CatalogQueryRunner("postgresql://nowhere.invalid/x").run("no_such", {})


# --- params -------------------------------------------------------------------------------------


def test_defaults_and_naive_times_become_utc() -> None:
    p = validate_params(get_query("run_list"), {"since": "2026-12-01", "as_of": "2026-12-20T10:00"})
    assert (p.days, p.limit) == (7, 500)
    assert p.since == datetime(2026, 12, 1, tzinfo=UTC)
    assert p.as_of == datetime(2026, 12, 20, 10, tzinfo=UTC)


@pytest.mark.parametrize(
    ("name", "params", "match"),
    [
        ("run_list", {"nope": 1}, "nope"),
        ("run_list", {"limit": 0}, "limit"),
        ("run_list", {"limit": 50_001}, "limit"),
        ("run_list", {"days": 0}, "days"),
        ("run_list", {"status": "done"}, "status"),
        ("run_list", {"since": "2026-12-10", "until": "2026-12-01"}, "since"),
        ("quarantine_by_rule", {"status": "failed"}, "status"),
        ("quarantine_sample", {"pipeline_id": "p"}, "entity"),
        ("bank_quarter", {"quarter": "2024-Q1"}, "quarter"),
        ("reconciliation", {"mismatches_only": "maybe"}, "mismatches_only"),
    ],
)
def test_bad_params_are_refused(name: str, params: dict[str, object], match: str) -> None:
    with pytest.raises(QueryParamsError, match=match):
        validate_params(get_query(name), params)


def test_query_specific_params() -> None:
    p = validate_params(get_query("bank_quarter"), {"cert": "1001", "quarter": "2024Q1"})
    assert (p.cert, p.quarter) == (1001, "2024Q1")
    sample = validate_params(get_query("quarantine_sample"), {"pipeline_id": "p", "entity": "e"})
    assert sample.limit == 50


# --- windows and as-of --------------------------------------------------------------------------

NOW = datetime(2026, 12, 22, 12, tzinfo=UTC)


def test_run_window_defaults() -> None:
    w = resolve_window("runs", since=None, until=None, days=7, as_of=None, now=NOW)
    assert (w.since, w.until) == (NOW - timedelta(days=7), NOW)
    as_of = NOW - timedelta(days=3)
    w = resolve_window("runs", since=None, until=None, days=2, as_of=as_of, now=NOW)
    assert (w.since, w.until) == (as_of - timedelta(days=2), as_of)
    until = NOW - timedelta(days=1)
    w = resolve_window("runs", since=None, until=until, days=1, as_of=as_of, now=NOW)
    assert (w.since, w.until) == (until - timedelta(days=1), until)
    w = resolve_window("runs", since=as_of, until=None, days=30, as_of=None, now=NOW)
    assert (w.since, w.until) == (as_of, NOW)


def test_explicit_and_no_window() -> None:
    w = resolve_window("explicit", since=None, until=None, days=7, as_of=NOW, now=NOW)
    assert (w.since, w.until) == (None, None)
    w = resolve_window("explicit", since=NOW, until=None, days=7, as_of=None, now=NOW)
    assert (w.since, w.until) == (NOW, None)
    w = resolve_window("none", since=NOW, until=NOW, days=7, as_of=None, now=NOW)
    assert (w.since, w.until) == (None, None)


def test_as_of_from_row() -> None:
    a = as_of_from_row(NOW, (NOW, date(2021, 5, 25), list(range(300, 0, -1))))
    assert a.analysed_at == NOW and a.data_as_of == NOW
    assert a.business_as_of == datetime(2021, 5, 25, tzinfo=UTC)
    assert len(a.run_ids) == 200 and a.run_ids[0] == 300
    empty = as_of_from_row(NOW, (None, None, None))
    assert (empty.data_as_of, empty.business_as_of, empty.run_ids) == (None, None, ())
    assert business_time(datetime(2026, 1, 1)) == datetime(2026, 1, 1, tzinfo=UTC)
    assert utc(datetime(2026, 1, 1)).tzinfo is UTC


# --- values and masking -------------------------------------------------------------------------


def test_json_values_keep_numbers_numeric() -> None:
    assert to_json_value(Decimal("1836250000")) == 1836250000
    assert isinstance(to_json_value(Decimal("1836250000")), int)
    assert to_json_value(Decimal("12.50")) == 12.5
    assert to_json_value(Decimal("12.00")) == 12.0
    assert to_json_value(Decimal("NaN")) is None
    assert to_json_value(date(2026, 12, 18)) == "2026-12-18"
    assert to_json_value(NOW) == "2026-12-22T12:00:00+00:00"
    assert to_json_value({"a": [Decimal("1.5")]}) == {"a": [1.5]}


def test_mask_rows_masks_columns_and_json_keys() -> None:
    cols = ("id", "email", "row_data")
    rows = [(1, "a@x", {"email": "a@x", "n": 1}), (2, None, {"nested": {"email": "b@x"}})]
    masked = mask_rows(cols, rows, {"email"}, show_pii=False)
    assert masked[0] == (1, MASK, {"email": MASK, "n": 1})
    assert masked[1] == (2, None, {"nested": {"email": MASK}})
    assert mask_rows(cols, rows, {"email"}, show_pii=True) == [tuple(r) for r in rows]


def test_show_pii_follows_the_inspector_switch() -> None:
    assert show_pii_from_env({}) is False
    assert show_pii_from_env({"INSPECT_SHOW_PII": "true"}) is True


def test_common_params_model_is_the_base_of_every_query() -> None:
    assert all(issubclass(q.params_model, QueryParams) for q in QUERIES.values())
