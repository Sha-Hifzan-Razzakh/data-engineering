"""Every query against the Inspector demo database (real engine runs, nothing faked in ctl)."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg
import pytest

from de_assist.data import QUERIES, CatalogQueryRunner, catalog, run_query
from de_assist.data.executor import render
from de_assist.types import QueryRunner
from de_core.inspect.demo import DemoSummary
from tests.assist.data.sqlcheck import assert_read_only_select

pytestmark = pytest.mark.db

ALL = {"days": 3650, "limit": 50_000}
SAMPLE = {"pipeline_id": "e1_p1_core_banking", "entity": "transaction"}


def _params(name: str) -> dict[str, Any]:
    return {**ALL, **SAMPLE} if name == "quarantine_sample" else dict(ALL)


def scalar(conn: psycopg.Connection, query: str, params: Any = None) -> Any:
    row = conn.execute(query, params).fetchone()
    return None if row is None else row[0]


@pytest.mark.parametrize("name", list(QUERIES))
def test_every_query_returns_its_declared_columns(conn: psycopg.Connection, name: str) -> None:
    result = run_query(conn, name, _params(name))
    assert result.name == name
    assert result.columns == QUERIES[name].columns
    assert all(len(r) == len(result.columns) for r in result.rows)
    assert result.row_count == len(result.rows)
    assert result.as_of.analysed_at.tzinfo is not None
    assert len(result.sql_sha256) == 64
    if QUERIES[name].required and name not in ("account_month", "bank_quarter"):
        assert result.missing_sources == QUERIES[name].required  # P2 CFPB/DLD, P5 not in demo
        assert result.rows == ()
    else:
        assert result.missing_sources == ()
        assert result.rows, f"{name} found nothing in the demo"


@pytest.mark.parametrize("name", list(QUERIES))
def test_rendered_sql_is_read_only_and_hashed(conn: psycopg.Connection, name: str) -> None:
    text, as_of_text = render(conn, name, _params(name))
    assert_read_only_select(text)
    assert_read_only_select(as_of_text)
    result = run_query(conn, name, _params(name))
    assert result.sql_sha256 == hashlib.sha256(text.encode()).hexdigest()


def test_values_are_json_safe(conn: psycopg.Connection) -> None:
    run = run_query(conn, "run_list", ALL)
    row = dict(zip(run.columns, run.rows[0], strict=True))
    assert isinstance(row["run_id"], int) and isinstance(row["rows_read"], int)
    assert isinstance(row["started_at"], str) and row["started_at"].endswith("+00:00")
    assert isinstance(row["duration_s"], float)
    month = run_query(conn, "account_month", {})
    first = dict(zip(month.columns, month.rows[0], strict=True))
    assert len(first["month_start"]) == 10 and first["month_start"].endswith("-01")
    assert isinstance(first["closing_balance_aed"], int | float)
    assert isinstance(first["accounts"], int)


# --- runs ---------------------------------------------------------------------------------------


def test_run_list_and_summary_agree_with_ctl_run(conn: psycopg.Connection) -> None:
    runs = run_query(conn, "run_list", ALL)
    assert runs.row_count == scalar(conn, "SELECT count(*) FROM ctl.run")
    assert not runs.truncated
    summary = run_query(conn, "run_summary", ALL)
    direct = conn.execute(
        "SELECT pipeline_id, status, count(*), sum(rows_read), sum(rows_written),"
        " sum(rows_quarantined) FROM ctl.run GROUP BY 1, 2 ORDER BY 1, 2"
    ).fetchall()
    got = [r[:6] for r in summary.rows]
    assert got == [tuple(int(v) if not isinstance(v, str) else v for v in d) for d in direct]
    by_status = {(r[0], r[1]): r[2] for r in summary.rows}
    assert by_status[("e1_p1_core_banking", "failed")] == 1
    assert by_status[("e1_p1_core_banking", "skipped")] == 1


def test_run_list_filters(conn: psycopg.Connection, demo: DemoSummary) -> None:
    failed = run_query(conn, "run_list", {**ALL, "status": "failed"})
    assert [r[0] for r in failed.rows] == [demo.failed_run]
    p2 = run_query(conn, "run_list", {**ALL, "pipeline_id": "e1_p2_fdic"})
    assert sorted(r[0] for r in p2.rows) == sorted(demo.p2_runs)
    entity = run_query(conn, "run_list", {**ALL, "entity": "financials"})
    assert {r[1] for r in entity.rows} == {"e1_p2_fdic"}


def test_window_days_since_until(conn: psycopg.Connection) -> None:
    now = scalar(conn, "SELECT max(started_at) FROM ctl.run") + timedelta(minutes=1)

    def direct(since: datetime, until: datetime) -> int:
        return int(
            scalar(
                conn,
                "SELECT count(*) FROM ctl.run WHERE started_at >= %s AND started_at <= %s",
                (since, until),
            )
        )

    for days in (1, 2, 7):
        got = run_query(conn, "run_list", {"days": days}, now=now)
        assert got.row_count == direct(now - timedelta(days=days), now), days
        assert got.params["until"] == now.isoformat()
    assert (
        run_query(conn, "run_list", {"days": 1}, now=now).row_count
        < run_query(conn, "run_list", {"days": 7}, now=now).row_count
    )
    since, until = now - timedelta(days=5), now - timedelta(days=2)
    got = run_query(conn, "run_list", {"since": since, "until": until})
    assert got.row_count == direct(since, until)
    assert all(since.isoformat() <= r[4] <= until.isoformat() for r in got.rows)
    got = run_query(conn, "run_list", {"until": until, "days": 1})
    assert got.row_count == direct(until - timedelta(days=1), until)


def test_as_of_hides_later_runs(conn: psycopg.Connection, demo: DemoSummary) -> None:
    as_of = scalar(conn, "SELECT started_at FROM ctl.run WHERE run_id = %s", (demo.failed_run,))
    got = run_query(conn, "run_list", {**ALL, "as_of": as_of})
    expected = conn.execute(
        "SELECT run_id FROM ctl.run WHERE started_at <= %s ORDER BY run_id", (as_of,)
    ).fetchall()
    assert sorted(r[0] for r in got.rows) == [r[0] for r in expected]
    assert max(r[0] for r in got.rows) == demo.failed_run
    assert got.as_of.data_as_of is not None and got.as_of.data_as_of <= as_of
    assert set(got.as_of.run_ids) <= {r[0] for r in got.rows}
    # the default window ends at as_of
    assert got.params["until"] == as_of.isoformat()
    status = run_query(conn, "pipelines_status", {"as_of": as_of})
    rows = {r[0]: r for r in status.rows}
    assert rows["e1_p1_core_banking"][4] == demo.failed_run  # last run then
    assert rows["e1_p2_fdic"][4] is None  # FDIC had not run yet
    steps = run_query(conn, "step_durations", {**ALL, "as_of": as_of})
    assert max(r[0] for r in steps.rows) == demo.failed_run
    gold = run_query(conn, "account_month", {"as_of": as_of})
    assert gold.rows == ()  # gold rows were all rewritten after the failure


def test_truncation_with_limit(conn: psycopg.Connection) -> None:
    got = run_query(conn, "run_list", {"days": 3650, "limit": 2})
    assert (got.row_count, got.truncated) == (2, True)
    total = scalar(conn, "SELECT count(*) FROM ctl.run")
    exact = run_query(conn, "run_list", {"days": 3650, "limit": total})
    assert (exact.row_count, exact.truncated) == (total, False)
    # as-of covers every run in scope, not only the rows returned
    assert len(got.as_of.run_ids) == total


def test_run_as_of_stamp(conn: psycopg.Connection) -> None:
    got = run_query(conn, "run_list", ALL)
    assert got.as_of.run_ids == tuple(sorted((r[0] for r in got.rows), reverse=True))
    assert got.as_of.data_as_of == scalar(conn, "SELECT max(ended_at) FROM ctl.run")
    replay = scalar(conn, "SELECT replay_date FROM src.replay_clock")
    assert got.as_of.business_as_of == datetime.combine(replay, datetime.min.time(), UTC)
    fdic = run_query(conn, "run_list", {**ALL, "pipeline_id": "e1_p2_fdic"})
    assert fdic.as_of.business_as_of is None  # the replay clock is P1's business time
    assert got.as_of.analysed_at <= datetime.now(UTC)


def test_failed_steps_and_durations(conn: psycopg.Connection, demo: DemoSummary) -> None:
    failed = run_query(conn, "failed_steps", ALL)
    rows = {r[0]: dict(zip(failed.columns, r, strict=True)) for r in failed.rows}
    assert rows[demo.failed_run]["run_status"] == "failed"
    assert "injected failure" in rows[demo.failed_run]["message"]
    assert rows[demo.resumed_run]["run_status"] == "succeeded"  # failed step, resumed run
    steps = run_query(conn, "step_durations", {**ALL, "pipeline_id": "e1_p2_fdic"})
    assert steps.row_count == scalar(
        conn,
        "SELECT count(*) FROM ctl.step_log s JOIN ctl.run r USING (run_id)"
        " WHERE r.pipeline_id = 'e1_p2_fdic'",
    )
    assert all(r[9] is not None and r[9] >= 0 for r in steps.rows)


def test_checks(conn: psycopg.Connection, demo: DemoSummary) -> None:
    recon = run_query(conn, "reconciliation", ALL)
    assert recon.row_count == scalar(conn, "SELECT count(*) FROM ctl.reconciliation")
    mism = run_query(conn, "reconciliation", {**ALL, "mismatches_only": True})
    assert all(r[6] is False for r in mism.rows)
    breaches = run_query(conn, "observation_breaches", ALL)
    assert breaches.row_count == scalar(conn, "SELECT count(*) FROM ctl.observation WHERE breached")
    volume = run_query(conn, "observation_breaches", {**ALL, "metric": "volume"})
    assert {r[3] for r in volume.rows} == {"volume"}
    assert demo.quarantine_run in {r[0] for r in volume.rows}


def test_freshness(conn: psycopg.Connection, demo: DemoSummary) -> None:
    got = run_query(conn, "freshness", {})
    assert got.row_count == scalar(conn, "SELECT count(*) FROM ctl.pipeline_entity WHERE enabled")
    rows = {(r[0], r[1]): dict(zip(got.columns, r, strict=True)) for r in got.rows}
    tx = rows[("e1_p1_core_banking", "transaction")]
    assert tx["load_type"] == "watermark" and tx["last_value"] is not None
    assert tx["last_success_run_id"] == max(demo.p1_runs)
    assert rows[("e1_p2_fdic", "financials")]["last_success_run_id"] in demo.p2_runs
    # the watermark moved after this as_of: its value then was not kept
    as_of = scalar(conn, "SELECT started_at FROM ctl.run WHERE run_id = %s", (demo.failed_run,))
    past = run_query(conn, "freshness", {"as_of": as_of})
    tx = {(r[0], r[1]): r for r in past.rows}[("e1_p1_core_banking", "transaction")]
    assert tx[3] is None and tx[4] is None
    assert tx[5] is not None and tx[5] < demo.failed_run


# --- quarantine ---------------------------------------------------------------------------------


def test_quarantine_by_rule_counts_unnested_rules(conn: psycopg.Connection) -> None:
    got = run_query(conn, "quarantine_by_rule", ALL)
    direct = conn.execute(
        "SELECT unnest(failed_rules) AS rule, (quarantined_at AT TIME ZONE 'UTC')::date AS day,"
        " count(*) FROM quarantine.transaction GROUP BY 1, 2"
    ).fetchall()
    assert {(r[2], r[3], r[4]) for r in got.rows} == {
        (d[0], d[1].isoformat(), d[2]) for d in direct
    }
    assert {r[1] for r in got.rows} == {"transaction"}
    assert got.as_of.run_ids == tuple(
        r[0]
        for r in conn.execute(
            "SELECT DISTINCT run_id FROM quarantine.transaction ORDER BY 1 DESC"
        ).fetchall()
    )
    open_only = run_query(conn, "quarantine_by_rule", {**ALL, "status": "open"})
    assert sum(r[4] for r in open_only.rows) == sum(r[4] for r in got.rows) - 1  # one discarded
    narrow = run_query(conn, "quarantine_by_rule", {**ALL, "entity": "account"})
    assert narrow.rows == () and narrow.missing_sources == ()


def test_quarantine_sample(conn: psycopg.Connection) -> None:
    got = run_query(conn, "quarantine_sample", {**SAMPLE, "limit": 2})
    assert (got.row_count, got.truncated) == (2, True)
    row = dict(zip(got.columns, got.rows[0], strict=True))
    assert isinstance(row["row_data"], dict) and "trans_id" in row["row_data"]
    assert "failed_rules" not in row["row_data"] and "status" not in row["row_data"]
    assert row["failed_rules"] == [row["rule_id"]]
    fdic = run_query(conn, "quarantine_sample", {"pipeline_id": "e1_p2_fdic", "entity": "history"})
    assert fdic.rows == () and fdic.missing_sources == ()
    none = run_query(conn, "quarantine_sample", {"pipeline_id": "nope", "entity": "x"})
    assert (none.rows, none.missing_sources) == ((), ())


# --- gold ---------------------------------------------------------------------------------------


def test_account_month_totals_over_accounts(conn: psycopg.Connection) -> None:
    got = run_query(conn, "account_month", {})
    direct = conn.execute(
        "SELECT month_start, count(*), sum(closing_balance_aed), sum(transaction_count)"
        " FROM gold.agg_account_month GROUP BY 1 ORDER BY 1 DESC"
    ).fetchall()
    assert [(r[0], r[1], r[2], r[6]) for r in got.rows] == [
        (d[0].isoformat(), d[1], float(d[2]), d[3]) for d in direct
    ]
    assert got.as_of.business_as_of == datetime.combine(direct[0][0], datetime.min.time(), UTC)
    assert got.as_of.data_as_of == scalar(
        conn, "SELECT max(_updated_at) FROM gold.agg_account_month"
    )
    assert got.as_of.run_ids == tuple(
        r[0]
        for r in conn.execute(
            "SELECT DISTINCT _run_id FROM gold.agg_account_month ORDER BY 1 DESC"
        ).fetchall()
    )
    oldest = direct[-1][0]
    one = run_query(
        conn, "account_month", {"since": f"{oldest}T12:00:00", "until": f"{oldest}T13:00:00"}
    )
    assert [r[0] for r in one.rows] == [oldest.isoformat()]
    assert one.as_of.business_as_of == datetime.combine(oldest, datetime.min.time(), UTC)


def test_bank_quarter(conn: psycopg.Connection) -> None:
    got = run_query(conn, "bank_quarter", {})
    assert got.row_count == scalar(conn, "SELECT count(*) FROM gold.bank_quarter")
    first = dict(zip(got.columns, got.rows[0], strict=True))
    assert first["quarter"] == "2024Q1" and isinstance(first["assets_aed"], int)
    assert got.as_of.business_as_of == datetime(2024, 3, 31, tzinfo=UTC)
    assert run_query(conn, "bank_quarter", {"quarter": "2023Q4"}).rows == ()
    assert run_query(conn, "bank_quarter", {"cert": first["cert"]}).row_count == 1
    assert run_query(conn, "bank_quarter", {"since": "2024-04-01"}).rows == ()
    assert run_query(conn, "bank_quarter", {"until": "2024-01-01"}).row_count == got.row_count


# --- the runner ---------------------------------------------------------------------------------


def test_catalog_query_runner(demo: DemoSummary) -> None:
    runner: QueryRunner = CatalogQueryRunner(demo.dsn)
    assert [s.name for s in runner.catalog()] == [s.name for s in catalog()]
    assert runner.run("run_summary", ALL).rows


def test_catalog_query_runner_with_a_pool(demo: DemoSummary) -> None:
    pool_mod = pytest.importorskip("psycopg_pool")
    with pool_mod.ConnectionPool(demo.dsn, min_size=1, max_size=1, open=True) as pool:
        runner = CatalogQueryRunner(pool=pool)
        first = runner.run("run_list", {**ALL, "limit": 3})
        second = runner.run("freshness", {})
    assert first.row_count == 3 and second.rows


def test_runner_from_env(demo: DemoSummary) -> None:
    runner = CatalogQueryRunner.from_env({"INSPECT_DSN": demo.dsn, "INSPECT_SHOW_PII": "1"})
    assert runner.show_pii is True
    with pytest.raises(ValueError, match="INSPECT_DSN"):
        CatalogQueryRunner.from_env({})
