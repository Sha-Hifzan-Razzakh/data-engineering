"""Known issues A4 and A5: a reused result counts for the schedule, and old runs are pruned."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

import psycopg
import pytest

from de_assist.analytics import marts, runner
from de_assist.analytics.recipe import params_hash
from de_assist.analytics.runner import due, run_recipe, run_scheduled
from de_core.state.migrate import downgrade, upgrade
from tests.assist.analytics.fakes import NOW, FakeQueryRunner
from tests.assist.analytics.test_marts_db import _runs

pytestmark = pytest.mark.db

RECIPE = "run_reliability_daily"


@pytest.fixture
def dsn(pg_dsn: str) -> str:
    upgrade(pg_dsn)
    return pg_dsn


def _run(dsn: str, recipe_run_id: int) -> dict[str, Any]:
    with psycopg.connect(dsn) as conn:
        found = marts.get_run(conn, recipe_run_id)
    assert found is not None
    return found


def _columns(dsn: str) -> set[str]:
    with psycopg.connect(dsn) as conn:
        rows = conn.execute(
            "SELECT column_name FROM information_schema.columns"
            " WHERE table_schema = 'assist' AND table_name = 'recipe_run'"
        ).fetchall()
    return {r[0] for r in rows}


def test_migration_0007_up_and_down(pg_dsn: str) -> None:
    upgrade(pg_dsn)
    assert {"last_checked_at", "reuse_count"} <= _columns(pg_dsn)
    with psycopg.connect(pg_dsn) as conn, pytest.raises(psycopg.errors.CheckViolation):
        conn.execute(
            "INSERT INTO assist.recipe_run (recipe, version, params_hash, fingerprint,"
            " triggered_by, reuse_count) VALUES ('r', '1', repeat('a', 64), repeat('b', 64),"
            " 'cli', -1)"
        )
    downgrade(pg_dsn, "0006")
    assert not {"last_checked_at", "reuse_count"} & _columns(pg_dsn)
    upgrade(pg_dsn)
    assert {"last_checked_at", "reuse_count"} <= _columns(pg_dsn)


# --- A4: reuse is a check ------------------------------------------------------------------------


def test_reuse_stamps_the_reused_run(dsn: str) -> None:
    fake = FakeQueryRunner({"run_list": _runs()})
    kw: dict[str, Any] = {"query_runner": fake, "write_dsn": dsn, "triggered_by": "cli"}
    first = run_recipe(RECIPE, {}, now=NOW, **kw)
    fresh = _run(dsn, first.recipe_run_id)
    assert fresh["last_checked_at"] is None and fresh["reuse_count"] == 0

    later = NOW + timedelta(minutes=30)
    again = run_recipe(RECIPE, {}, now=later, **kw)
    assert again.reused and again.recipe_run_id == first.recipe_run_id
    assert again.as_of.analysed_at == NOW  # the result is still the one computed at NOW
    stamped = _run(dsn, first.recipe_run_id)
    assert stamped["last_checked_at"] == later and stamped["reuse_count"] == 1

    # a slower call that started earlier does not move the check back; it still counts
    run_recipe(RECIPE, {}, now=NOW + timedelta(minutes=10), **kw)
    stamped = _run(dsn, first.recipe_run_id)
    assert stamped["last_checked_at"] == later and stamped["reuse_count"] == 2

    # the API shape carries both fields
    from de_assist.db.store import run_dict

    shown = run_dict(stamped)
    assert shown["last_checked_at"] == later.isoformat() and shown["reuse_count"] == 2
    with psycopg.connect(dsn) as conn:
        latest = marts.latest_run(conn, RECIPE, params_hash(runner.get(RECIPE).parse_params({})))
        listed = marts.recipe_runs(conn, RECIPE)
    assert latest is not None and latest["reuse_count"] == 2
    assert listed[0]["last_checked_at"] == later


def test_failing_stamp_does_not_fail_the_reuse(
    dsn: str, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    fake = FakeQueryRunner({"run_list": _runs()})
    kw: dict[str, Any] = {"query_runner": fake, "write_dsn": dsn, "triggered_by": "cli"}
    first = run_recipe(RECIPE, {}, now=NOW, **kw)

    def refused(*args: Any, **kwargs: Any) -> None:
        raise psycopg.errors.InsufficientPrivilege("permission denied for table recipe_run")

    monkeypatch.setattr(marts, "mark_reused", refused)
    again = run_recipe(RECIPE, {}, now=NOW + timedelta(hours=1), **kw)
    assert again.reused and again.recipe_run_id == first.recipe_run_id and again.rows
    assert "could not record the reuse" in caplog.text
    assert _run(dsn, first.recipe_run_id)["reuse_count"] == 0


def test_due_counts_from_the_last_check() -> None:
    old = NOW - timedelta(hours=30)
    assert due("daily", old, NOW)
    assert not due("daily", old, NOW, last_checked_at=NOW - timedelta(hours=2))
    assert due("daily", old, NOW, last_checked_at=NOW - timedelta(hours=20))
    assert due("daily", None, NOW, last_checked_at=None)
    # a check older than the run (cannot happen, but) does not make a fresh run due
    assert not due("daily", NOW - timedelta(hours=1), NOW, last_checked_at=old)


def test_run_scheduled_on_unchanged_data_is_not_due_after_a_reuse(dsn: str) -> None:
    fake = FakeQueryRunner({"run_list": _runs()})
    yesterday = NOW - timedelta(hours=25)
    computed = run_recipe(
        RECIPE, {}, query_runner=fake, write_dsn=dsn, triggered_by="airflow", now=yesterday
    )
    assert not computed.reused

    first = run_scheduled(query_runner=fake, write_dsn=dsn, now=NOW, names=[RECIPE])
    assert [(o.status, o.recipe_run_id) for o in first] == [("reused", computed.recipe_run_id)]
    reads = len(fake.calls)

    # before the fix the recipe stayed due and this read the inputs again ("reused")
    second = run_scheduled(
        query_runner=fake, write_dsn=dsn, now=NOW + timedelta(hours=1), names=[RECIPE]
    )
    assert [(o.status, o.recipe_run_id) for o in second] == [("not_due", computed.recipe_run_id)]
    assert len(fake.calls) == reads, "a recipe that is not due reads nothing"

    # a day after the check it is due again, and reused again on the same data
    third = run_scheduled(
        query_runner=fake, write_dsn=dsn, now=NOW + timedelta(hours=21), names=[RECIPE]
    )
    assert [o.status for o in third] == ["reused"]
    assert _run(dsn, computed.recipe_run_id)["reuse_count"] == 2


# --- A5: pruning ---------------------------------------------------------------------------------


def _cite(dsn: str, recipe_run_id: int) -> None:
    with psycopg.connect(dsn) as conn:
        row = conn.execute(
            "INSERT INTO assist.analysis (question, status) VALUES ('q', 'answered')"
            " RETURNING analysis_id"
        ).fetchone()
        assert row is not None
        conn.execute(
            "INSERT INTO assist.analysis_source (analysis_id, label, kind, name, analysed_at,"
            " recipe_run_id) VALUES (%s, 'M1', 'mart', %s, now(), %s)",
            (row[0], RECIPE, recipe_run_id),
        )


def _ids(dsn: str) -> set[int]:
    with psycopg.connect(dsn) as conn:
        return {int(r[0]) for r in conn.execute("SELECT recipe_run_id FROM assist.recipe_run")}


def _mart_rows(dsn: str, recipe_run_id: int) -> int:
    with psycopg.connect(dsn) as conn:
        row = conn.execute(
            "SELECT count(*) FROM analytics.run_reliability_daily WHERE recipe_run_id = %s",
            (recipe_run_id,),
        ).fetchone()
    assert row is not None
    return int(row[0])


def _history(dsn: str) -> dict[str, int]:
    """Runs of one recipe at several ages: which may go and which must stay."""
    ok = FakeQueryRunner({"run_list": _runs()})
    bad = FakeQueryRunner({"run_list": _runs(truncated=True)})
    kw: dict[str, Any] = {"write_dsn": dsn, "triggered_by": "airflow", "reuse": False}

    def at(age_days: int, fake: FakeQueryRunner = ok, **params: Any) -> int:
        try:
            return run_recipe(
                RECIPE, params, query_runner=fake, now=NOW - timedelta(days=age_days), **kw
            ).recipe_run_id
        except runner.RecipeError:
            with psycopg.connect(dsn) as conn:
                row = conn.execute("SELECT max(recipe_run_id) FROM assist.recipe_run").fetchone()
            assert row is not None
            return int(row[0])

    runs = {
        "old": at(200),  # old, uncited, superseded: goes
        "cited": at(150),  # old but an analysis cites it: stays
        "failed": at(120, bad),  # old failed run: goes
        "recent_failed": at(10, bad),  # failed but recent: stays
        "newest": at(1),  # the latest result: stays
        "only_of_its_params": at(300, days=14),  # old, but the newest of days=14: stays
    }
    _cite(dsn, runs["cited"])
    return runs


def test_prune_dry_run_reports_and_deletes_nothing(dsn: str) -> None:
    runs = _history(dsn)
    before = _ids(dsn)
    rows_old = _mart_rows(dsn, runs["old"])
    assert rows_old > 0
    with psycopg.connect(dsn) as conn:
        report = marts.prune_runs(conn, older_than=timedelta(days=90), now=NOW)
    assert report.execute is False and report.cutoff == NOW - timedelta(days=90)
    assert set(report.recipe_run_ids) == {runs["old"], runs["failed"]}
    assert (report.runs, report.mart_rows) == (2, rows_old)
    assert report.recipes == {RECIPE: marts.PruneRecipe(runs=2, failed=1, mart_rows=rows_old)}
    assert _ids(dsn) == before


def test_prune_execute_deletes_old_uncited_runs_and_their_rows(dsn: str) -> None:
    runs = _history(dsn)
    with psycopg.connect(dsn) as conn:
        report = marts.prune_runs(conn, older_than=timedelta(days=90), now=NOW, execute=True)
    assert report.execute and report.runs == 2
    left = _ids(dsn)
    assert runs["old"] not in left and runs["failed"] not in left
    kept = ("cited", "recent_failed", "newest", "only_of_its_params")
    assert {runs[k] for k in kept} <= left
    assert _mart_rows(dsn, runs["old"]) == 0  # ON DELETE CASCADE
    assert _mart_rows(dsn, runs["newest"]) > 0 and _mart_rows(dsn, runs["cited"]) > 0

    with psycopg.connect(dsn) as conn:
        again = marts.prune_runs(conn, older_than=timedelta(days=90), now=NOW, execute=True)
        assert again.runs == 0 and again.recipes == {}
        # a shorter horizon reaches the recent failure, never the cited or the latest runs
        short = marts.prune_runs(conn, older_than=timedelta(days=5), now=NOW, execute=True)
        assert set(short.recipe_run_ids) == {runs["recent_failed"]}
        with pytest.raises(ValueError, match="positive"):
            marts.prune_runs(conn, older_than=timedelta(0), now=NOW)
    assert {runs[k] for k in ("cited", "newest", "only_of_its_params")} <= _ids(dsn)
