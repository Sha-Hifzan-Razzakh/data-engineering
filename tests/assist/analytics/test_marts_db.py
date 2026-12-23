"""Migration 0006, the runner end to end and the mart reads, on a temporary Postgres."""

from __future__ import annotations

import uuid
from collections.abc import Iterator, Mapping
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg
import pytest

from de_assist.analytics import marts
from de_assist.analytics.recipe import (
    RecipeError,
    RecipeOutputError,
    RecipeParams,
    get,
    params_hash,
    recipe,
    registry,
    unregister,
)
from de_assist.analytics.runner import (
    CatalogRecipeRunner,
    RecipeInputError,
    due,
    run_recipe,
    run_scheduled,
)
from de_assist.types import QueryResult, RecipeRunner
from de_core.state.migrate import downgrade, upgrade
from tests.assist.analytics.fakes import DATA_AS_OF, NOW, FakeQueryRunner, result

pytestmark = pytest.mark.db

P1 = "e1_p1_core_banking"

RUNS = [
    {
        "run_id": 11,
        "pipeline_id": P1,
        "status": "succeeded",
        "started_at": "2026-12-20T01:00:00+00:00",
        "duration_s": 120.0,
        "rows_written": 50,
        "rows_quarantined": 1,
    },
    {
        "run_id": 12,
        "pipeline_id": P1,
        "status": "failed",
        "started_at": "2026-12-21T01:00:00+00:00",
        "duration_s": 3.0,
        "rows_written": 0,
        "rows_quarantined": 0,
    },
    {
        "run_id": 13,
        "pipeline_id": P1,
        "status": "succeeded",
        "started_at": "2026-12-22T01:00:00+00:00",
        "duration_s": 130.55,
        "rows_written": 60,
        "rows_quarantined": 0,
    },
]


def _runs(**kw: Any) -> QueryResult:
    kw.setdefault("run_ids", (11, 12, 13))
    kw.setdefault("business_as_of", datetime(2026, 12, 21, tzinfo=UTC))
    return result("run_list", RUNS, **kw)


@pytest.fixture
def dsn(pg_dsn: str) -> str:
    upgrade(pg_dsn)
    return pg_dsn


@pytest.fixture
def scratch() -> Iterator[list[str]]:
    names: list[str] = []
    yield names
    for n in names:
        unregister(n)


def _runs_of(dsn: str, name: str) -> list[dict[str, Any]]:
    with psycopg.connect(dsn) as conn:
        return marts.recipe_runs(conn, name, limit=100)


def _mart_count(dsn: str, table: str) -> int:
    with psycopg.connect(dsn) as conn:
        row = conn.execute(f"SELECT count(*) FROM analytics.{table}").fetchone()
    assert row is not None
    return int(row[0])


# --- migration ----------------------------------------------------------------------------------


def _analytics_tables(dsn: str) -> set[str]:
    with psycopg.connect(dsn) as conn:
        rows = conn.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = 'analytics'"
        ).fetchall()
    return {r[0] for r in rows}


def test_migration_0006_up_and_down(pg_dsn: str) -> None:
    upgrade(pg_dsn)
    assert _analytics_tables(pg_dsn) == set(registry())
    with psycopg.connect(pg_dsn) as conn:
        for name, r in registry().items():
            # every recipe declares exactly the table's columns, after the standard ones
            assert marts.recipe_columns(conn, name) == r.spec.columns, name
            pk = conn.execute(
                "SELECT array_agg(a.attname ORDER BY k.ord) FROM pg_index i"
                " CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord)"
                " JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum"
                " WHERE i.indrelid = to_regclass(%s) AND i.indisprimary",
                (r.spec.mart,),
            ).fetchone()
            assert pk is not None and tuple(pk[0]) == ("recipe_run_id", *r.spec.key), name
        types = dict(marts.mart_columns(conn, "run_reliability_daily"))
        assert types["day"] == "date"
        assert types["success_rate"] == "numeric(5,2)"
        assert types["params_hash"] == "character(64)"
        assert dict(marts.mart_columns(conn, "freshness_sla"))["breached"] == "boolean"
    downgrade(pg_dsn, "0005")
    assert _analytics_tables(pg_dsn) == set()
    upgrade(pg_dsn)
    assert _analytics_tables(pg_dsn) == set(registry())


# --- runner -------------------------------------------------------------------------------------


def test_first_run_writes_then_identical_run_reuses(dsn: str) -> None:
    fake = FakeQueryRunner({"run_list": _runs()})
    first = run_recipe(
        "run_reliability_daily",
        {"days": 7},
        query_runner=fake,
        write_dsn=dsn,
        triggered_by="cli",
        now=NOW,
    )
    assert fake.calls == [("run_list", {"days": 7, "limit": 50000})]
    assert not first.reused
    assert first.mart == "analytics.run_reliability_daily"
    assert first.columns == get("run_reliability_daily").spec.columns
    assert first.row_count == 3 and not first.truncated
    assert first.rows[2] == (P1, "2026-12-22", 1, 1, 0, 0, 100.0, 130.6, 130.6, 60, 0)
    assert first.as_of.analysed_at == NOW
    assert first.as_of.data_as_of == DATA_AS_OF
    assert first.as_of.business_as_of == datetime(2026, 12, 21, tzinfo=UTC)
    assert first.as_of.run_ids == (11, 12, 13)
    assert first.params["days"] == 7

    (stored,) = _runs_of(dsn, "run_reliability_daily")
    assert stored["recipe_run_id"] == first.recipe_run_id
    assert stored["status"] == "succeeded"
    assert stored["triggered_by"] == "cli"
    assert stored["rows_written"] == 3
    assert stored["started_at"] == NOW and stored["ended_at"] == NOW
    assert stored["data_as_of"] == DATA_AS_OF
    assert stored["run_ids"] == [11, 12, 13]
    assert stored["params_hash"] == params_hash(
        get("run_reliability_daily").parse_params(first.params)
    )
    assert stored["inputs"]["runs"] | {"rows_sha256": "-"} == {
        "name": "run_list",
        "params": {"days": 7, "limit": 50000},
        "row_count": 3,
        "truncated": False,
        "analysed_at": NOW.isoformat(),
        "data_as_of": DATA_AS_OF.isoformat(),
        "business_as_of": "2026-12-21T00:00:00+00:00",
        "sql_sha256": "a" * 64,
        "rows_sha256": "-",
        "missing_sources": [],
    }
    with psycopg.connect(dsn) as conn:
        std = conn.execute(
            "SELECT DISTINCT recipe_run_id, analysed_at, data_as_of, business_as_of,"
            " recipe_version, params_hash FROM analytics.run_reliability_daily"
        ).fetchall()
    assert std == [
        (
            first.recipe_run_id,
            NOW,
            DATA_AS_OF,
            datetime(2026, 12, 21, tzinfo=UTC),
            "1",
            stored["params_hash"],
        )
    ]

    later = NOW + timedelta(hours=3)
    second = run_recipe(
        "run_reliability_daily",
        {"days": 7},
        query_runner=fake,
        write_dsn=dsn,
        triggered_by="agent",
        now=later,
    )
    assert second.reused
    assert second.recipe_run_id == first.recipe_run_id
    assert second.rows == first.rows  # read back from the mart, same values and types
    assert second.as_of == first.as_of  # the stored run's time, not now
    assert second.row_count == 3
    assert len(_runs_of(dsn, "run_reliability_daily")) == 1
    assert _mart_count(dsn, "run_reliability_daily") == 3


def test_changed_inputs_or_no_reuse_make_a_new_run(dsn: str) -> None:
    fake = FakeQueryRunner({"run_list": _runs()})
    kw: dict[str, Any] = {"query_runner": fake, "write_dsn": dsn, "triggered_by": "api"}
    a = run_recipe("run_reliability_daily", {}, **kw)
    fake.results["run_list"] = _runs(data_as_of=DATA_AS_OF + timedelta(days=1))
    b = run_recipe("run_reliability_daily", {}, **kw)
    assert not b.reused and b.recipe_run_id != a.recipe_run_id
    fake.results["run_list"] = replace(fake.results["run_list"], sql_sha256="b" * 64)
    c = run_recipe("run_reliability_daily", {}, **kw)
    assert not c.reused and c.recipe_run_id != b.recipe_run_id
    d = run_recipe("run_reliability_daily", {}, reuse=False, **kw)
    assert not d.reused and d.recipe_run_id != c.recipe_run_id
    e = run_recipe("run_reliability_daily", {"days": 8}, **kw)  # other params
    assert not e.reused
    f = run_recipe("run_reliability_daily", {"days": 8}, **kw)
    assert f.reused and f.recipe_run_id == e.recipe_run_id
    assert len(_runs_of(dsn, "run_reliability_daily")) == 5
    assert _mart_count(dsn, "run_reliability_daily") == 15


def test_timestamps_and_booleans_round_trip_through_the_mart(dsn: str) -> None:
    rows = [
        {
            "pipeline_id": P1,
            "entity": "account",
            "last_success_at": "2026-12-21T05:30:00.250+00:00",
        },
        {"pipeline_id": P1, "entity": "loan", "last_success_at": None},
    ]
    fake = FakeQueryRunner({"freshness": result("freshness", rows)})
    kw: dict[str, Any] = {"query_runner": fake, "write_dsn": dsn, "triggered_by": "ui"}
    fresh = run_recipe("freshness_sla", {}, **kw)
    again = run_recipe("freshness_sla", {}, **kw)
    assert again.reused and again.rows == fresh.rows
    assert fresh.rows[0] == (P1, "account", "2026-12-21T05:30:00.250000+00:00", 27.5, 26.0, True)
    # read an hour later: the lag moves, so the stored result is not reused
    fake.results["freshness"] = result("freshness", rows, analysed_at=NOW + timedelta(hours=1))
    later = run_recipe("freshness_sla", {}, **kw)
    assert not later.reused and later.rows[0][3] == 28.5


def test_row_cap_truncates_the_returned_rows_only(dsn: str) -> None:
    fake = FakeQueryRunner({"run_list": _runs()})
    kw: dict[str, Any] = {"query_runner": fake, "write_dsn": dsn, "triggered_by": "cli"}
    capped = run_recipe("run_reliability_daily", {}, row_cap=2, **kw)
    assert (len(capped.rows), capped.row_count, capped.truncated) == (2, 3, True)
    reused = run_recipe("run_reliability_daily", {}, row_cap=2, **kw)
    assert reused.reused and (len(reused.rows), reused.row_count, reused.truncated) == (2, 3, True)
    assert reused.rows == capped.rows
    assert _mart_count(dsn, "run_reliability_daily") == 3


def test_empty_input_succeeds_with_no_rows(dsn: str) -> None:
    fake = FakeQueryRunner()  # every query empty, data_as_of unknown
    res = run_recipe(
        "complaint_trend", {}, query_runner=fake, write_dsn=dsn, triggered_by="cli", now=NOW
    )
    assert (res.rows, res.row_count, res.as_of.data_as_of) == ((), 0, None)
    (stored,) = _runs_of(dsn, "complaint_trend")
    assert (stored["status"], stored["rows_written"]) == ("succeeded", 0)
    again = run_recipe("complaint_trend", {}, query_runner=fake, write_dsn=dsn, triggered_by="cli")
    assert again.reused and again.rows == ()


def test_analysis_id_is_stored_only_when_the_analysis_exists(dsn: str) -> None:
    with psycopg.connect(dsn) as conn:
        row = conn.execute(
            "INSERT INTO assist.analysis (question, status) VALUES ('q', 'answered')"
            " RETURNING analysis_id"
        ).fetchone()
    assert row is not None
    kw: dict[str, Any] = {"write_dsn": dsn, "triggered_by": "agent", "reuse": False}
    run_recipe(
        "run_reliability_daily", {}, query_runner=FakeQueryRunner(), analysis_id=str(row[0]), **kw
    )
    run_recipe(
        "run_reliability_daily",
        {},
        query_runner=FakeQueryRunner(),
        analysis_id=str(uuid.uuid4()),
        **kw,
    )
    newest, oldest = _runs_of(dsn, "run_reliability_daily")
    assert oldest["analysis_id"] == row[0]
    assert newest["analysis_id"] is None


class _Params(RecipeParams):
    pass


def _scratch_recipe(
    scratch: list[str], name: str, mart: str, columns: tuple[str, ...], fn: Any
) -> None:
    scratch.append(name)
    recipe(
        name=name,
        version="1",
        mart=mart,
        inputs={"runs": ("run_list", lambda p, at: p.query_params())},
        key=(columns[0], columns[1]),
        columns=columns,
        description="test",
        params=_Params,
    )(fn)


def test_failing_recipe_marks_the_run_failed(dsn: str, scratch: list[str]) -> None:
    def boom(inputs: Mapping[str, QueryResult], params: _Params) -> list[dict[str, Any]]:
        return [{"a": 1 / 0, "b": 1}]

    _scratch_recipe(scratch, "t_boom", "analytics.t_boom", ("a", "b"), boom)
    with pytest.raises(RecipeError, match="ZeroDivisionError") as info:
        run_recipe("t_boom", {}, query_runner=FakeQueryRunner(), write_dsn=dsn, triggered_by="cli")
    assert isinstance(info.value.__cause__, ZeroDivisionError)
    (stored,) = _runs_of(dsn, "t_boom")
    assert stored["status"] == "failed"
    assert stored["error"].startswith("ZeroDivisionError")
    assert stored["ended_at"] is not None


def test_wrong_output_marks_the_run_failed(dsn: str, scratch: list[str]) -> None:
    def wrong(inputs: Mapping[str, QueryResult], params: _Params) -> list[dict[str, Any]]:
        return [{"a": 1}]

    _scratch_recipe(scratch, "t_wrong", "analytics.t_wrong", ("a", "b"), wrong)
    with pytest.raises(RecipeOutputError):
        run_recipe("t_wrong", {}, query_runner=FakeQueryRunner(), write_dsn=dsn, triggered_by="cli")
    (stored,) = _runs_of(dsn, "t_wrong")
    assert stored["status"] == "failed" and "keys differ" in stored["error"]


def test_database_error_rolls_back_the_rows(dsn: str, scratch: list[str]) -> None:
    cols = get("reconciliation_health").spec.columns

    def overflow(inputs: Mapping[str, QueryResult], params: _Params) -> list[dict[str, Any]]:
        ok = dict(zip(cols, (P1, "account", 1, 0, 0.0, None), strict=True))
        bad = dict(zip(cols, (P1, "loan", 1, 1, 1e9, 4), strict=True))  # numeric(5,2) overflow
        return [ok, bad]

    _scratch_recipe(scratch, "t_overflow", "analytics.reconciliation_health", cols, overflow)
    with pytest.raises(RecipeError, match="NumericValueOutOfRange"):
        run_recipe(
            "t_overflow", {}, query_runner=FakeQueryRunner(), write_dsn=dsn, triggered_by="cli"
        )
    (stored,) = _runs_of(dsn, "t_overflow")
    assert stored["status"] == "failed" and stored["rows_written"] == 0
    assert _mart_count(dsn, "reconciliation_health") == 0


def test_truncated_input_fails_the_run(dsn: str) -> None:
    fake = FakeQueryRunner({"run_list": _runs(truncated=True)})
    with pytest.raises(RecipeInputError, match="truncated"):
        run_recipe(
            "run_reliability_daily", {}, query_runner=fake, write_dsn=dsn, triggered_by="cli"
        )
    (stored,) = _runs_of(dsn, "run_reliability_daily")
    assert stored["status"] == "failed"
    assert stored["inputs"]["runs"]["truncated"] is True
    assert _mart_count(dsn, "run_reliability_daily") == 0


def test_failing_input_query_raises_without_a_run(dsn: str) -> None:
    fake = FakeQueryRunner(fail={"run_list": RuntimeError("statement timeout")})
    with pytest.raises(RecipeInputError, match="statement timeout"):
        run_recipe(
            "run_reliability_daily", {}, query_runner=fake, write_dsn=dsn, triggered_by="cli"
        )
    assert _runs_of(dsn, "run_reliability_daily") == []


def test_bad_trigger_and_params_raise_before_any_read(dsn: str) -> None:
    fake = FakeQueryRunner()
    with pytest.raises(RecipeError, match="triggered_by"):
        run_recipe("run_reliability_daily", {}, query_runner=fake, write_dsn=dsn, triggered_by="x")  # type: ignore[arg-type]
    with pytest.raises(RecipeError, match="days"):
        run_recipe(
            "run_reliability_daily",
            {"days": -1},
            query_runner=fake,
            write_dsn=dsn,
            triggered_by="cli",
        )
    assert fake.calls == []


# --- reads ----------------------------------------------------------------------------------------


def test_latest_run_and_mart_rows(dsn: str) -> None:
    fake = FakeQueryRunner({"run_list": _runs()})
    kw: dict[str, Any] = {"query_runner": fake, "write_dsn": dsn, "triggered_by": "cli"}
    a = run_recipe("run_reliability_daily", {"days": 7}, now=NOW, **kw)
    b = run_recipe("run_reliability_daily", {"days": 14}, now=NOW + timedelta(minutes=5), **kw)
    r = get("run_reliability_daily")
    with psycopg.connect(dsn) as conn:
        latest = marts.latest_run(conn, "run_reliability_daily")
        assert latest is not None and latest["recipe_run_id"] == b.recipe_run_id
        h7 = params_hash(r.parse_params({"days": 7}))
        by_hash = marts.latest_run(conn, "run_reliability_daily", h7)
        assert by_hash is not None and by_hash["recipe_run_id"] == a.recipe_run_id
        assert marts.latest_run(conn, "run_reliability_daily", "0" * 64) is None
        assert marts.latest_run(conn, "complaint_trend") is None

        page = marts.mart_rows(conn, "run_reliability_daily")
        assert (page.recipe_run_id, page.total) == (b.recipe_run_id, 3)
        assert page.rows == b.rows and page.columns == r.spec.columns
        second = marts.mart_rows(conn, "run_reliability_daily", a.recipe_run_id, limit=2, offset=1)
        assert second.rows == a.rows[1:3] and second.total == 3

        empty = marts.mart_rows(conn, "complaint_trend")
        assert (empty.recipe_run_id, empty.rows, empty.total) == (None, (), 0)
        run = marts.get_run(conn, a.recipe_run_id)
        assert run is not None and run["params"]["days"] == 7


def test_catalog_recipe_runner(dsn: str) -> None:
    runner: RecipeRunner = CatalogRecipeRunner(
        FakeQueryRunner({"run_list": _runs()}), dsn, row_cap=1
    )
    assert [s.name for s in runner.catalog()] == sorted(registry())
    res = runner.run("run_reliability_daily", {}, triggered_by="api")
    assert (len(res.rows), res.truncated) == (1, True)
    assert runner.run("run_reliability_daily", {}, triggered_by="api").reused


# --- schedule -------------------------------------------------------------------------------------


def test_due() -> None:
    assert due("daily", None, NOW)
    assert not due("daily", NOW - timedelta(hours=19), NOW)
    assert due("daily", NOW - timedelta(hours=20), NOW)
    assert not due("weekly", NOW - timedelta(days=6), NOW)
    assert due("weekly", NOW - timedelta(days=6, hours=12), NOW)


def test_run_scheduled(dsn: str) -> None:
    fake = FakeQueryRunner({"run_list": _runs()}, fail={"complaint_month": RuntimeError("down")})
    out = {o.recipe: o for o in run_scheduled(query_runner=fake, write_dsn=dsn, now=NOW)}
    assert set(out) == set(registry())
    assert out["complaint_trend"].status == "failed"
    assert "down" in (out["complaint_trend"].error or "")
    assert {o.status for n, o in out.items() if n != "complaint_trend"} == {"ran"}
    first_id = out["run_reliability_daily"].recipe_run_id
    assert _runs_of(dsn, "run_reliability_daily")[0]["triggered_by"] == "airflow"

    fake.fail.clear()
    soon = {
        o.recipe: o.status
        for o in run_scheduled(
            query_runner=fake, write_dsn=dsn, now=NOW + timedelta(hours=1), triggered_by="cli"
        )
    }
    assert soon.pop("complaint_trend") == "ran"  # no succeeded run yet: still due
    assert set(soon.values()) == {"not_due"}

    tomorrow = {
        o.recipe: o
        for o in run_scheduled(query_runner=fake, write_dsn=dsn, now=NOW + timedelta(hours=21))
    }
    assert tomorrow["bank_quarter_movers"].status == "not_due"  # weekly
    assert tomorrow["run_reliability_daily"].status == "reused"  # same data
    assert tomorrow["run_reliability_daily"].recipe_run_id == first_id

    week = run_scheduled(
        query_runner=fake, write_dsn=dsn, now=NOW + timedelta(days=7), names=["bank_quarter_movers"]
    )
    assert [(o.recipe, o.status) for o in week] == [("bank_quarter_movers", "reused")]
