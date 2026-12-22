"""FDIC callables: quarter arithmetic, runtime filters and the DAG wiring (no database)."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest

from de_core.errors import ConfigError
from e1.orchestration.dag_spec import load_dag_spec
from e1.p2 import fdic
from e1.p2.common import load_pipeline, pipeline_path

REPO = Path(__file__).resolve().parents[3]


@pytest.mark.parametrize(
    ("day", "end"),
    [
        (date(2024, 1, 1), date(2024, 3, 31)),
        (date(2024, 3, 31), date(2024, 3, 31)),
        (date(2024, 5, 9), date(2024, 6, 30)),
        (date(2024, 9, 30), date(2024, 9, 30)),
        (date(2024, 12, 2), date(2024, 12, 31)),
    ],
)
def test_quarter_end(day: date, end: date) -> None:
    assert fdic.quarter_end(day) == end


def test_next_and_last_completed_quarter() -> None:
    assert fdic.next_quarter_end(date(2024, 12, 31)) == date(2025, 3, 31)
    assert fdic.next_quarter_end(date(2024, 2, 1)) == date(2024, 6, 30)
    assert fdic.last_completed_quarter_end(date(2024, 8, 1)) == date(2024, 6, 30)
    assert fdic.last_completed_quarter_end(date(2024, 9, 30)) == date(2024, 9, 30)
    assert fdic.last_completed_quarter_end(date(2025, 1, 5)) == date(2024, 12, 31)
    assert fdic.repdte(date(2024, 3, 31)) == "20240331"


def test_with_params_adds_the_filter_and_keeps_the_hash() -> None:
    loaded = load_pipeline("fdic")
    filtered = fdic.with_params(loaded, "financials", {"filters": "REPDTE:20240331"})
    assert filtered.config_hash == loaded.config_hash
    http = filtered.config.entity("financials").http
    assert http is not None
    assert http.params["filters"] == "REPDTE:20240331"
    assert http.params["fields"] == "CERT,REPDTE,ASSET,DEP,NETINC"
    assert http.params["format"] == "json"  # source-level default still merged
    original = loaded.config.entity("financials").http
    assert original is not None and "filters" not in original.params
    with pytest.raises(ConfigError, match="no entity"):
        fdic.with_params(loaded, "nope", {})


def test_explicit_quarter_must_be_a_quarter_end() -> None:
    with pytest.raises(ConfigError, match="not a quarter end"):
        fdic.load_financials(quarter="2024-03-30", dsn="postgresql://unused/db")


def test_pipeline_config_is_valid() -> None:
    assert pipeline_path("fdic").exists()
    cfg = load_pipeline("fdic").config
    assert [e.name for e in cfg.entities] == ["institution", "financials", "history"]
    assert cfg.entity("history").entity.primary_key == ["event_id"]
    assert [g.table for g in cfg.gold] == ["gold.bank_quarter"]


def test_dag_uses_the_real_callables() -> None:
    spec = load_dag_spec(REPO / "airflow" / "config" / "dags" / "e1_fdic_weekly.yaml")
    callables = {t.task_id: t.callable for t in spec.tasks}
    assert callables == {
        "refresh": "e1.p2.fdic.refresh",
        "load_financials": "e1.p2.fdic.load_financials",
        "build_gold": "e1.p2.fdic.build_gold",
    }
    refresh = next(t for t in spec.tasks if t.task_id == "refresh")
    assert refresh.expand is not None and refresh.expand.values == ["institutions", "history"]
    load = next(t for t in spec.tasks if t.task_id == "load_financials")
    assert load.short_circuit_on_return_code == [3]
