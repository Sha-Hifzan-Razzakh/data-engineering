"""Each recipe on hand-made inputs, with the exact rows it must return."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime
from typing import Any

import pytest

from de_assist.analytics.recipe import RecipeParamsError, get
from de_assist.analytics.recipes.bank_quarter_movers import quarter_start
from tests.assist.analytics.fakes import NOW, result

P1, P2 = "e1_p1_core_banking", "e1_p2_fdic"


def run(name: str, rows: Sequence[Mapping[str, Any]], **params: Any) -> list[dict[str, Any]]:
    r = get(name)
    (input_name,) = r.inputs
    query = r.inputs[input_name][0]
    return r.compute({input_name: result(query, rows)}, r.parse_params(params))


def test_every_recipe_returns_nothing_for_empty_inputs() -> None:
    for name in (
        "run_reliability_daily",
        "step_duration_profile",
        "quarantine_trend",
        "freshness_sla",
        "reconciliation_health",
        "account_balance_trend",
        "complaint_trend",
        "bank_quarter_movers",
    ):
        assert run(name, []) == [], name


# --- run_reliability_daily ----------------------------------------------------------------------


def _run(rid: int, status: str, started: str, dur: float | None, pid: str = P1) -> dict[str, Any]:
    return {
        "run_id": rid,
        "pipeline_id": pid,
        "status": status,
        "started_at": started,
        "duration_s": dur,
        "rows_written": 100 if status == "succeeded" else 0,
        "rows_quarantined": 2 if status == "succeeded" else 0,
    }


def test_run_reliability_daily() -> None:
    rows = [
        _run(1, "succeeded", "2026-12-18T01:00:00+00:00", 100.0),
        _run(2, "succeeded", "2026-12-18T05:00:00+00:00", 200.0),
        _run(3, "succeeded", "2026-12-18T09:00:00+00:00", 300.0),
        _run(4, "failed", "2026-12-18T10:00:00+00:00", 5.0),
        _run(5, "skipped", "2026-12-18T11:00:00+00:00", 0.1),
        _run(6, "running", "2026-12-18T12:00:00+00:00", None),
        # 23:30 at UTC-2 is 01:30 UTC the next day
        _run(7, "skipped", "2026-12-18T23:30:00-02:00", 0.0),
        _run(8, "succeeded", "2026-12-18T02:00:00+00:00", 42.25, pid=P2),
    ]
    assert run("run_reliability_daily", rows) == [
        {
            "pipeline_id": P1,
            "day": "2026-12-18",
            "runs": 5,
            "succeeded": 3,
            "failed": 1,
            "skipped": 1,
            "success_rate": 75.0,
            "p50_duration_s": 200.0,
            "p95_duration_s": 290.0,
            "rows_written": 300,
            "rows_quarantined": 6,
        },
        {
            "pipeline_id": P1,
            "day": "2026-12-19",
            "runs": 1,
            "succeeded": 0,
            "failed": 0,
            "skipped": 1,
            "success_rate": None,  # only skipped: no denominator
            "p50_duration_s": None,
            "p95_duration_s": None,
            "rows_written": 0,
            "rows_quarantined": 0,
        },
        {
            "pipeline_id": P2,
            "day": "2026-12-18",
            "runs": 1,
            "succeeded": 1,
            "failed": 0,
            "skipped": 0,
            "success_rate": 100.0,
            "p50_duration_s": 42.3,  # half-up
            "p95_duration_s": 42.3,
            "rows_written": 100,
            "rows_quarantined": 2,
        },
    ]


def test_run_reliability_only_running_runs_give_no_row() -> None:
    assert run("run_reliability_daily", [_run(1, "running", "2026-12-18T01:00:00Z", None)]) == []


# --- step_duration_profile ----------------------------------------------------------------------


def _step(
    rid: int, step: str, dur: float | None, run_dur: float | None, status: str = "succeeded"
) -> dict[str, Any]:
    return {
        "run_id": rid,
        "pipeline_id": P1,
        "step": step,
        "status": status,
        "duration_s": dur,
        "run_duration_s": run_dur,
    }


def test_step_duration_profile() -> None:
    rows = [
        # run 1 (100 s): extract runs per entity, 20 + 10 s
        _step(1, "extract", 20.0, 100.0),
        _step(1, "extract", 10.0, 100.0),
        _step(1, "gold", 50.0, 100.0),
        # run 2 (200 s)
        _step(2, "extract", 60.0, 200.0),
        _step(2, "gold", 100.0, 200.0),
        # run 3 failed in gold: the failed step does not count, extract does
        _step(3, "extract", 40.0, 90.0),
        _step(3, "gold", 45.0, 90.0, status="failed"),
        # run 4: duration unknown (still running): counts in percentiles, not in the share
        _step(4, "extract", 50.0, None),
        _step(4, "gold", None, None),
    ]
    assert run("step_duration_profile", rows) == [
        {
            "pipeline_id": P1,
            "step": "extract",
            "runs": 4,
            "p50_s": 45.0,  # 30, 40, 50, 60
            "p95_s": 58.5,  # pos 2.85: 50 + 0.85 * 10
            "max_s": 60.0,
            "share_of_run_pct": 33.33,  # (30 + 60 + 40) / (100 + 200 + 90)
        },
        {
            "pipeline_id": P1,
            "step": "gold",
            "runs": 2,
            "p50_s": 75.0,
            "p95_s": 97.5,
            "max_s": 100.0,
            "share_of_run_pct": 50.0,  # 150 / 300
        },
    ]


def test_step_duration_profile_share_is_none_without_run_durations() -> None:
    out = run("step_duration_profile", [_step(1, "extract", 0.0, None)])
    assert out[0]["share_of_run_pct"] is None
    zero = run("step_duration_profile", [_step(1, "extract", 0.0, 0.0)])
    assert zero[0]["share_of_run_pct"] is None  # 0 / 0


# --- quarantine_trend -----------------------------------------------------------------------------


def _q(entity: str, rule: str, day: str, n: int) -> dict[str, Any]:
    return {"pipeline_id": P1, "entity": entity, "rule": rule, "day": day, "rows": n}


def test_quarantine_trend() -> None:
    rows = [
        _q("transaction", "T01", "2026-12-17", 4),
        _q("transaction", "T01", "2026-12-18", 6),
        _q("transaction", "T02", "2026-12-18", 2),
        _q("transaction", "T02", "2026-12-20", 3),  # 19th had none: no comparison
        _q("account", "A01", "2026-12-18", 1),
    ]
    assert run("quarantine_trend", rows) == [
        {
            "pipeline_id": P1,
            "entity": "account",
            "rule": "A01",
            "day": "2026-12-18",
            "rows": 1,
            "change_vs_prev_day_pct": None,
            "share_of_entity_pct": 100.0,
        },
        {
            "pipeline_id": P1,
            "entity": "transaction",
            "rule": "T01",
            "day": "2026-12-17",
            "rows": 4,
            "change_vs_prev_day_pct": None,
            "share_of_entity_pct": 100.0,
        },
        {
            "pipeline_id": P1,
            "entity": "transaction",
            "rule": "T01",
            "day": "2026-12-18",
            "rows": 6,
            "change_vs_prev_day_pct": 50.0,
            "share_of_entity_pct": 75.0,
        },
        {
            "pipeline_id": P1,
            "entity": "transaction",
            "rule": "T02",
            "day": "2026-12-18",
            "rows": 2,
            "change_vs_prev_day_pct": None,
            "share_of_entity_pct": 25.0,
        },
        {
            "pipeline_id": P1,
            "entity": "transaction",
            "rule": "T02",
            "day": "2026-12-20",
            "rows": 3,
            "change_vs_prev_day_pct": None,
            "share_of_entity_pct": 100.0,
        },
    ]


def test_quarantine_trend_sums_duplicate_cells() -> None:
    rows = [_q("account", "A01", "2026-12-18", 1), _q("account", "A01", "2026-12-18", 2)]
    assert [r["rows"] for r in run("quarantine_trend", rows)] == [3]


# --- freshness_sla --------------------------------------------------------------------------------


def _fresh(pid: str, entity: str, last: str | None) -> dict[str, Any]:
    return {
        "pipeline_id": pid,
        "entity": entity,
        "load_type": "incremental",
        "last_success_at": last,
    }


def test_freshness_sla_against_the_read_hour() -> None:
    # fakes.NOW is 09:30 UTC: the reference is 09:00
    rows = [
        _fresh(P1, "transaction", "2026-12-21T09:00:00+00:00"),  # 24 h
        _fresh(P1, "account", "2026-12-21T05:30:00+00:00"),  # 27.5 h
        _fresh(P1, "loan", None),
        _fresh(P2, "financials", "2026-12-17T09:00:00+00:00"),  # 120 h, weekly SLA
    ]
    assert run("freshness_sla", rows) == [
        {
            "pipeline_id": P1,
            "entity": "account",
            "last_success_at": "2026-12-21T05:30:00+00:00",
            "lag_hours": 27.5,
            "sla_hours": 26.0,
            "breached": True,
        },
        {
            "pipeline_id": P1,
            "entity": "loan",
            "last_success_at": None,
            "lag_hours": None,
            "sla_hours": 26.0,
            "breached": True,
        },
        {
            "pipeline_id": P1,
            "entity": "transaction",
            "last_success_at": "2026-12-21T09:00:00+00:00",
            "lag_hours": 24.0,
            "sla_hours": 26.0,
            "breached": False,
        },
        {
            "pipeline_id": P2,
            "entity": "financials",
            "last_success_at": "2026-12-17T09:00:00+00:00",
            "lag_hours": 120.0,
            "sla_hours": 170.0,
            "breached": False,
        },
    ]


def test_freshness_sla_with_as_of_and_overrides() -> None:
    rows = [_fresh(P1, "transaction", "2026-12-21T09:00:00Z")]
    out = run(
        "freshness_sla",
        rows,
        as_of=datetime(2026, 12, 21, 21, 20, tzinfo=UTC),
        sla_overrides={P1: 12},
    )
    assert out[0]["lag_hours"] == 12.33
    assert (out[0]["sla_hours"], out[0]["breached"]) == (12.0, True)
    # a success after the reference time does not give a negative lag
    early = run("freshness_sla", rows, as_of=datetime(2026, 12, 21, tzinfo=UTC))
    assert (early[0]["lag_hours"], early[0]["breached"]) == (0.0, False)


# --- reconciliation_health ------------------------------------------------------------------------


def _rec(rid: int, entity: str, layer: str, matches: bool | None) -> dict[str, Any]:
    return {
        "run_id": rid,
        "pipeline_id": P1,
        "entity": entity,
        "layer": layer,
        "row_count": 10,
        "matches_source": matches,
    }


def test_reconciliation_health() -> None:
    rows = [
        _rec(1, "transaction", "src", None),
        _rec(1, "transaction", "bronze", True),
        _rec(1, "transaction", "silver", True),
        _rec(2, "transaction", "bronze", True),
        _rec(2, "transaction", "silver", False),
        _rec(3, "transaction", "silver", False),
        _rec(3, "transaction", "gold", False),
        _rec(4, "transaction", "bronze", True),
        _rec(4, "account", "src", None),  # never compared
    ]
    assert run("reconciliation_health", rows) == [
        {
            "pipeline_id": P1,
            "entity": "account",
            "runs_checked": 0,
            "mismatches": 0,
            "mismatch_rate": None,
            "last_mismatch_run_id": None,
        },
        {
            "pipeline_id": P1,
            "entity": "transaction",
            "runs_checked": 4,
            "mismatches": 2,
            "mismatch_rate": 50.0,
            "last_mismatch_run_id": 3,
        },
    ]


# --- account_balance_trend ------------------------------------------------------------------------


def _acct(month: str, closing: float, accounts: int = 10) -> dict[str, Any]:
    return {
        "month_start": month,
        "accounts": accounts,
        "closing_balance_aed": closing,
        "avg_daily_balance_aed": closing / 2,
        "credits_aed": 1000.005,
        "debits_aed": 999.994,
        "transaction_count": 7,
    }


def test_account_balance_trend() -> None:
    rows = [
        _acct("2026-10-01", 2000.0),
        _acct("2026-09-01", 0.0),  # out of order on purpose
        _acct("2026-11-01", 2500.5),
        _acct("2027-01-01", 3000.0),  # December missing: no comparison
    ]
    out = run("account_balance_trend", rows)
    assert [(r["month_start"], r["closing_balance_aed"], r["mom_change_pct"]) for r in out] == [
        ("2026-09-01", 0.0, None),
        ("2026-10-01", 2000.0, None),  # previous balance zero
        ("2026-11-01", 2500.5, 25.03),
        ("2027-01-01", 3000.0, None),
    ]
    assert out[2] == {
        "month_start": "2026-11-01",
        "accounts": 10,
        "closing_balance_aed": 2500.5,
        "mom_change_pct": 25.03,
        "avg_daily_balance_aed": 1250.25,
        "credits_aed": 1000.01,
        "debits_aed": 999.99,
    }


def test_account_balance_trend_crosses_the_year() -> None:
    out = run("account_balance_trend", [_acct("2025-12-01", 100.0), _acct("2026-01-01", 90.0)])
    assert out[1]["mom_change_pct"] == -10.0


def test_business_recipes_read_the_whole_history_by_default() -> None:
    for name in ("account_balance_trend", "complaint_trend"):
        r = get(name)
        ((_, qp),) = r.input_params(r.parse_params({}), NOW).values()
        assert qp == {"limit": 50000}, name  # no days: the gold queries ignore it
        p = r.parse_params({"since": "2026-01-01", "until": "2026-06-01"})
        ((_, qp),) = r.input_params(p, NOW).values()
        assert qp == {"since": "2026-01-01", "until": "2026-06-01", "limit": 50000}, name


# --- complaint_trend ------------------------------------------------------------------------------


def _c(product: str, month: str, n: int, timely: float | None = 98.765) -> dict[str, Any]:
    return {"product": product, "month_start": month, "complaints": n, "timely_pct": timely}


def test_complaint_trend() -> None:
    rows = [
        _c("Mortgage", "2026-07-01", 10),
        _c("Mortgage", "2026-08-01", 20),
        _c("Mortgage", "2026-09-01", 15),
        _c("Mortgage", "2026-11-01", 30),  # October missing
        _c("Credit card", "2026-09-01", 0, None),
        _c("Credit card", "2026-10-01", 5),
    ]
    out = run("complaint_trend", rows)
    assert [
        (r["product"], r["month_start"], r["complaints"], r["mom_change_pct"], r["rolling_3m_avg"])
        for r in out
    ] == [
        ("Credit card", "2026-09-01", 0, None, None),
        ("Credit card", "2026-10-01", 5, None, None),  # previous month had 0
        ("Mortgage", "2026-07-01", 10, None, None),
        ("Mortgage", "2026-08-01", 20, 100.0, None),
        ("Mortgage", "2026-09-01", 15, -25.0, 15.0),
        ("Mortgage", "2026-11-01", 30, None, None),
    ]
    assert out[0]["timely_pct"] is None
    assert out[1]["timely_pct"] == 98.77


def test_complaint_trend_rolling_average_rounds() -> None:
    rows = [_c("Loan", "2026-01-01", 1), _c("Loan", "2026-02-01", 1), _c("Loan", "2026-03-01", 2)]
    assert run("complaint_trend", rows)[-1]["rolling_3m_avg"] == 1.33


# --- bank_quarter_movers --------------------------------------------------------------------------


def _bank(q: str, cert: int, change: float | None, name: str | None = None) -> dict[str, Any]:
    return {
        "quarter": q,
        "bank_name": name or f"Bank {cert}",
        "cert": cert,
        "assets_aed": 1_000_000.0 + cert,
        "assets_qoq_change_pct": change,
    }


def test_bank_quarter_movers_ranks_with_ties_and_keeps_risers_and_fallers() -> None:
    rows = [
        _bank("2026Q2", 1, 1.0),
        _bank("2026Q3", 1, 5.0, "First State Bank"),
        _bank("2026Q3", 2, 10.0, "First State Bank"),  # same name, other cert
        _bank("2026Q3", 3, 5.0),
        _bank("2026Q3", 4, -3.0),
        _bank("2026Q3", 5, -8.123),
        _bank("2026Q3", 6, None),  # first quarter: no change, no rank
    ]
    out = run("bank_quarter_movers", rows, top=1)
    assert [
        (r["quarter"], r["cert"], r["assets_qoq_change_pct"], r["rank_by_change"]) for r in out
    ] == [
        ("2026Q2", 1, 1.0, 1),  # one bank: riser and faller at once, listed once
        ("2026Q3", 2, 10.0, 1),
        ("2026Q3", 5, -8.12, 5),
    ]
    everything = run("bank_quarter_movers", rows, top=0)
    q3 = [(r["cert"], r["rank_by_change"]) for r in everything if r["quarter"] == "2026Q3"]
    assert q3 == [(2, 1), (1, 2), (3, 2), (4, 4), (5, 5), (6, None)]
    assert everything[1] == {
        "quarter": "2026Q3",
        "cert": 2,
        "bank_name": "First State Bank",
        "assets_aed": 1000002.0,
        "assets_qoq_change_pct": 10.0,
        "rank_by_change": 1,
    }


def test_bank_quarter_movers_keeps_the_latest_quarters() -> None:
    rows = [_bank(q, 1, 1.0) for q in ("2025Q3", "2025Q4", "2026Q1", "2026Q2", "2026Q3")]
    out = run("bank_quarter_movers", rows, quarters=2)
    assert [r["quarter"] for r in out] == ["2026Q2", "2026Q3"]


def test_quarter_start() -> None:
    assert quarter_start(date(2026, 12, 22)) == date(2026, 10, 1)
    assert quarter_start(date(2026, 12, 22), 4) == date(2025, 10, 1)
    assert quarter_start(date(2026, 1, 1), 1) == date(2025, 10, 1)
    assert quarter_start(date(2026, 3, 31), 9) == date(2023, 10, 1)


def test_bank_quarter_movers_always_reads_a_bounded_window() -> None:
    r = get("bank_quarter_movers")

    def qp(**params: Any) -> dict[str, Any]:
        ((query, out),) = r.input_params(r.parse_params(params), NOW).values()
        assert query == "bank_quarter"
        return out

    # the gold query ignores days: the window is an explicit since (a date), never days
    # NOW is 2026-12-22 (2026Q4): 4 quarters back is 2025Q4, so 2025Q4..2026Q4 (5 quarters)
    assert qp() == {"since": "2025-10-01", "limit": 50000}
    assert qp(quarters=1) == {"since": "2026-07-01", "limit": 50000}
    # as_of moves the reference quarter (and is passed on)
    assert qp(as_of="2026-05-10T12:00:00Z") == {
        "since": "2025-04-01",
        "as_of": "2026-05-10T12:00:00+00:00",
        "limit": 50000,
    }
    # until moves it too and bounds the end; since given wins
    assert qp(until="2024-08-15") == {"since": "2023-07-01", "until": "2024-08-15", "limit": 50000}
    assert qp(since="2020-01-01") == {"since": "2020-01-01", "limit": 50000}
    # the widest window (8 quarters kept, 9 read) stays under the input limit at ~4,500 banks
    assert 9 * 4_500 < 50_000
    with pytest.raises(RecipeParamsError):
        r.parse_params({"quarters": 9})


def test_recipes_parse_the_query_value_types() -> None:
    """ASSIST-03 returns whole numerics as int, others as float, times as ISO strings."""
    runs = [
        {
            "run_id": 1,
            "pipeline_id": P1,
            "status": "succeeded",
            "started_at": "2026-12-18T01:00:00.123456+00:00",
            "duration_s": 12,
            "rows_written": 5,
            "rows_quarantined": 0,
        }
    ]
    out = run("run_reliability_daily", runs)
    assert (out[0]["day"], out[0]["p50_duration_s"], out[0]["rows_written"]) == (
        "2026-12-18",
        12.0,
        5,
    )
    banks = [
        {
            "quarter": "2026Q3",
            "bank_name": "B",
            "cert": 7,
            "assets_aed": 36725000,
            "assets_qoq_change_pct": 2,
        }
    ]
    assert run("bank_quarter_movers", banks)[0]["assets_aed"] == 36725000.0
    months = [
        {
            "month_start": "2026-11-01",
            "accounts": 3,
            "closing_balance_aed": 10,
            "avg_daily_balance_aed": 9.5,
            "credits_aed": 1,
            "debits_aed": 0,
        }
    ]
    assert run("account_balance_trend", months)[0]["closing_balance_aed"] == 10.0
