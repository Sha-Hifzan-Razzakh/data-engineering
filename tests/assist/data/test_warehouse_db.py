"""Queries over tables the demo never fills (P2 CFPB and DLD gold, P5 match metrics), PII
masking of quarantine samples, both quarantine layouts and missing sources."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime

import psycopg
import pytest

from de_assist.data import run_query
from de_assist.data.masking import MASK
from de_core.state.migrate import upgrade

pytestmark = pytest.mark.db

ALL = {"days": 3650}


Wh = tuple[psycopg.Connection, dict[str, int]]


@pytest.fixture
def wh(warehouse: tuple[str, dict[str, int]]) -> Iterator[Wh]:
    dsn, runs = warehouse
    with psycopg.connect(dsn, autocommit=True) as c:
        yield c, runs


def _dicts(result: object) -> list[dict[str, object]]:
    from de_assist.types import QueryResult

    assert isinstance(result, QueryResult)
    return [dict(zip(result.columns, r, strict=True)) for r in result.rows]


def test_complaint_month(wh: Wh) -> None:
    conn, runs = wh
    got = run_query(conn, "complaint_month", {})
    rows = {(r["product"], r["month_start"]): r for r in _dicts(got)}
    oct_ = rows[("Mortgage", "2024-10-01")]
    # two companies: 3 complaints at 100% timely and 1 at 0% -> 75%, weighted by complaints
    assert (oct_["complaints"], oct_["timely_pct"], oct_["disputed_count"]) == (4, 75.0, 1)
    assert rows[("Credit card", "2024-11-01")]["timely_pct"] is None
    assert got.rows[0][1] == "2024-11-01"  # newest month first
    assert got.as_of.business_as_of == datetime(2024, 11, 1, tzinfo=UTC)
    assert got.as_of.data_as_of == datetime(2026, 12, 4, 9, tzinfo=UTC)
    assert got.as_of.run_ids == (runs["cfpb2"], runs["cfpb1"])
    # as_of before the second load hides its rows (gold keeps no history)
    past = run_query(conn, "complaint_month", {"as_of": "2026-12-03T00:00:00Z"})
    assert {(r[0], r[1]) for r in past.rows} == {("Mortgage", "2024-10-01")}
    assert past.as_of.run_ids == (runs["cfpb1"],)
    assert past.as_of.business_as_of == datetime(2024, 10, 1, tzinfo=UTC)
    # business-time window and product filter
    nov = run_query(conn, "complaint_month", {"since": "2024-11-15", "until": "2024-11-30"})
    assert {r[1] for r in nov.rows} == {"2024-11-01"}
    card = run_query(conn, "complaint_month", {"product": "Credit card"})
    assert [r[2] for r in card.rows] == [5]


def test_dubai_mortgage_month(wh: Wh) -> None:
    conn, runs = wh
    got = run_query(conn, "dubai_mortgage_month", {})
    rows = {r["area_name"]: r for r in _dicts(got)}
    assert rows["Marsa Dubai"]["mortgage_value_aed"] == 8000000
    assert rows["Business Bay"]["mortgage_value_aed"] == 3000000.5
    assert rows["Business Bay"]["mortgage_to_sales_ratio"] is None
    assert got.as_of.run_ids == (runs["cfpb2"],)
    assert run_query(conn, "dubai_mortgage_month", {"area_name": "Marsa Dubai"}).row_count == 1


def test_match_metrics(wh: Wh) -> None:
    conn, runs = wh
    got = run_query(conn, "match_metrics", ALL)
    assert got.row_count == 4 and got.missing_sources == ()
    first = _dicts(got)[0]
    assert (first["run_id"], first["run_status"]) == (runs["match2"], "failed")
    breached = run_query(conn, "match_metrics", {**ALL, "breached_only": True})
    assert [(r[0], r[5], r[6], r[7]) for r in breached.rows] == [
        (runs["match2"], "precision", 0.81, 0.97)
    ]
    assert breached.as_of.run_ids == (runs["match2"],)
    assert breached.as_of.business_as_of is None
    one = run_query(conn, "match_metrics", {**ALL, "metric": "candidate_pairs", "status": "failed"})
    assert [r[6] for r in one.rows] == [140]
    early = run_query(conn, "match_metrics", {**ALL, "as_of": "2026-12-03T12:00:00Z"})
    assert {r[0] for r in early.rows} == {runs["match1"]}
    assert early.as_of.data_as_of == datetime(2026, 12, 3, 8, 5, tzinfo=UTC)


def test_quarantine_sample_masks_pii(wh: Wh) -> None:
    conn, runs = wh
    params = {"pipeline_id": "t_crm", "entity": "client"}
    got = _dicts(run_query(conn, "quarantine_sample", params))
    by_id = {r["row_data"]["client_id"]: r for r in got}
    assert by_id[7]["row_data"]["birth_number"] == MASK
    assert by_id[8]["row_data"]["birth_number"] is None  # null stays null
    assert by_id[7]["failed_rules"] == ["t_crm.C01", "t_crm.C02"]
    assert by_id[7]["run_id"] == runs["crm1"]
    shown = _dicts(run_query(conn, "quarantine_sample", params, show_pii=True))
    assert {r["row_data"]["birth_number"] for r in shown} == {"706213", None}


def test_quarantine_sample_reads_the_api_layout(
    wh: Wh,
) -> None:
    conn, runs = wh
    got = run_query(conn, "quarantine_sample", {"pipeline_id": "t_crm", "entity": "lead"})
    row = _dicts(got)[0]
    assert row["quarantine_id"] is None and row["failed_rules"] == ["t_crm.L01"]
    assert row["run_id"] == runs["crm1"] and row["quarantined_at"] == "2026-12-03T08:00:00+00:00"
    data = row["row_data"]
    assert isinstance(data, dict)
    assert data["email"] == MASK and data["payload"] == {"email": MASK, "source": "web"}
    assert "_run_id" not in data and "rule_id" not in data


def test_quarantine_by_rule_reads_engine_tables_only(
    wh: Wh,
) -> None:
    conn, runs = wh
    got = run_query(conn, "quarantine_by_rule", {**ALL, "pipeline_id": "t_crm"})
    assert sorted((r[1], r[2], r[3], r[4]) for r in got.rows) == [
        ("client", "t_crm.C01", "2026-12-03", 1),
        ("client", "t_crm.C02", "2026-12-03", 2),
    ]
    assert got.missing_sources == ()  # the missing note table is skipped, others were read
    assert got.as_of.run_ids == (runs["crm1"],)
    early = run_query(conn, "quarantine_by_rule", {**ALL, "as_of": "2026-12-02T00:00:00Z"})
    assert early.rows == ()


def test_missing_quarantine_table(wh: Wh) -> None:
    conn, _ = wh
    params = {"pipeline_id": "t_crm", "entity": "note"}
    by_rule = run_query(conn, "quarantine_by_rule", {**ALL, **params})
    assert (by_rule.rows, by_rule.missing_sources) == ((), ("quarantine.t_note",))
    sample = run_query(conn, "quarantine_sample", params)
    assert (sample.rows, sample.missing_sources) == ((), ("quarantine.t_note",))
    assert sample.as_of.data_as_of is None and sample.as_of.run_ids == ()


def test_missing_gold_tables(pg_dsn: str) -> None:
    upgrade(pg_dsn)
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        for name, table in (
            ("account_month", "gold.agg_account_month"),
            ("complaint_month", "gold.agg_complaint_month"),
            ("bank_quarter", "gold.bank_quarter"),
            ("dubai_mortgage_month", "gold.agg_dubai_mortgage_month"),
            ("match_metrics", "ctl.match_metrics"),
        ):
            got = run_query(conn, name, {})
            assert (got.rows, got.row_count, got.truncated) == ((), 0, False)
            assert got.missing_sources == (table,)
            assert got.columns and len(got.sql_sha256) == 64
        # ctl queries on an empty, migrated database: empty, nothing missing
        for name in ("pipelines_status", "run_list", "freshness", "quarantine_by_rule"):
            got = run_query(conn, name, {})
            assert (got.rows, got.missing_sources) == ((), ())
            assert got.as_of.data_as_of is None and got.as_of.run_ids == ()
