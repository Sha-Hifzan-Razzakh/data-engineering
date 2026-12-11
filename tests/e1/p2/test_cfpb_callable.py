"""The CFPB task callables parse Airflow intervals and return the run's return code."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from de_core.errors import ConfigError, ReturnCode
from e1.orchestration.dag_spec import load_dag_spec
from e1.p2 import cfpb
from e1.p2.common import interval, parse_when, pipeline_path

REPO = Path(__file__).resolve().parents[3]


def test_parse_when_accepts_airflow_renderings() -> None:
    assert parse_when("2024-12-01T02:00:00+00:00") == datetime(2024, 12, 1, 2, tzinfo=UTC)
    assert parse_when("2024-12-01 02:00:00") == datetime(2024, 12, 1, 2, tzinfo=UTC)
    assert parse_when("None") is None and parse_when(None) is None
    assert interval(None, "2024-12-01") == (
        datetime(2024, 12, 1, tzinfo=UTC),
        datetime(2024, 12, 1, tzinfo=UTC),
    )


def test_pipeline_path_points_at_the_spec() -> None:
    assert pipeline_path("cfpb").exists()


def test_load_complaints_returns_the_run_code(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, Any] = {}

    class FakeConn:
        def __enter__(self) -> FakeConn:
            return self

        def __exit__(self, *exc: object) -> None:
            return None

    class Result:
        run_id, landed, merged, quarantined = 7, 3, 2, 0
        return_code = ReturnCode.SUCCESS_WITH_QUARANTINE

    def fake_run(conn: Any, loaded: Any, entity: str, **kwargs: Any) -> Result:
        seen.update(entity=entity, pipeline=loaded.config.pipeline.id, **kwargs)
        return Result()

    monkeypatch.setattr(cfpb, "connect", lambda dsn, autocommit: FakeConn())
    monkeypatch.setattr(cfpb, "run_entity", fake_run)
    code = cfpb.load_complaints(
        mode="api",
        interval_start="2024-11-30T02:00:00+00:00",
        interval_end="2024-12-01T02:00:00+00:00",
        dsn="postgresql://x/y",
    )
    assert code == 1
    assert seen["entity"] == "complaint" and seen["pipeline"] == "e1_p2_cfpb"
    assert seen["mode"] == "api"
    assert seen["interval"][1] == datetime(2024, 12, 1, 2, tzinfo=UTC)


def test_missing_dsn_is_a_config_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("E1BANK_DSN", raising=False)
    with pytest.raises(ConfigError, match="E1BANK_DSN"):
        cfpb.load_complaints()


def test_dag_uses_the_real_callables() -> None:
    spec = load_dag_spec(REPO / "airflow" / "config" / "dags" / "e1_cfpb_daily.yaml")
    callables = {t.task_id: t.callable for t in spec.tasks}
    assert callables == {
        "load": "e1.p2.cfpb.load_complaints",
        "build_gold": "e1.p2.cfpb.build_gold",
    }
    load = next(t for t in spec.tasks if t.task_id == "load")
    assert load.short_circuit_on_return_code == [3]
    assert load.params["interval_end"] == "{{ data_interval_end }}"
