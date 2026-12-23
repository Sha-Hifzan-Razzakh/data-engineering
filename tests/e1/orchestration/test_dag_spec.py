"""DAG spec validation; runs in the main CI without Airflow."""

from __future__ import annotations

import json
from datetime import timedelta
from pathlib import Path

import pytest
import yaml

from e1.orchestration.dag_spec import (
    DagSpecError,
    load_dag_spec,
    load_dag_specs,
    parse_duration,
)
from e1.orchestration.registry import TaskCallableError, invoke, resolve

ROOT = Path(__file__).resolve().parents[3]
CONFIG_DIR = ROOT / "airflow" / "config" / "dags"
POOLS = json.loads((ROOT / "airflow" / "config" / "pools.json").read_text())

MINIMAL = {
    "dag_id": "e1_minimal",
    "start_date": "2026-09-01",
    "schedule": "0 6 * * *",
    "tags": ["e1"],
    "tasks": [{"task_id": "one", "callable": "e1.orchestration.placeholders.placeholder"}],
}


def _write(tmp_path: Path, data: dict[str, object], name: str | None = None) -> Path:
    path = tmp_path / f"{name or data.get('dag_id', 'x')}.yaml"
    path.write_text(yaml.safe_dump(data))
    return path


def test_every_repo_dag_yaml_is_valid() -> None:
    specs = load_dag_specs(CONFIG_DIR)
    assert {s.dag_id for s in specs} == {
        "e1_berka_daily",
        "e1_ecb_rates",
        "e1_cfpb_daily",
        "e1_fdic_weekly",
        "e1_dld_daily",
        "e1_gold_daily",
        "e1_analytics_daily",
    }


def test_every_pool_used_exists_in_pools_json() -> None:
    for spec in load_dag_specs(CONFIG_DIR):
        pools = {spec.pool, *(t.pool for t in spec.tasks)} - {None}
        assert pools <= set(POOLS), f"{spec.dag_id} uses unknown pools {pools - set(POOLS)}"


def test_every_task_callable_resolves() -> None:
    for spec in load_dag_specs(CONFIG_DIR):
        for task in spec.tasks:
            assert callable(resolve(task.callable))


def test_analytics_dag_runs_after_the_p1_and_p2_daily_loads() -> None:
    # A fixed hour, later than every daily load it summarises (in the same time zone), so a
    # failed load still gets into the reliability marts the same day.
    specs = {s.dag_id: s for s in load_dag_specs(CONFIG_DIR)}
    analytics = specs["e1_analytics_daily"]
    assert analytics.schedule and not analytics.schedule_assets

    def hour(cron: str) -> int:
        return int(cron.split()[1])

    for dag_id in ("e1_berka_daily", "e1_cfpb_daily", "e1_dld_daily"):
        loads = specs[dag_id]
        assert loads.timezone == analytics.timezone and loads.schedule
        assert hour(loads.schedule) < hour(analytics.schedule), dag_id
    task = analytics.task("scheduled_recipes")
    assert task.callable == "de_assist.cli.scheduled_recipes"
    assert task.params == {"triggered_by": "airflow"}
    prune = analytics.task("prune_recipe_runs")
    assert prune.callable == "de_assist.cli.prune_recipe_runs"
    assert prune.depends_on == ["scheduled_recipes"]
    assert prune.params == {"older_than_days": 90, "execute": True}


def test_defaults_applied(tmp_path: Path) -> None:
    spec = load_dag_spec(_write(tmp_path, MINIMAL))
    assert spec.timezone == "Asia/Dubai"
    assert spec.catchup is False
    assert spec.max_active_runs == 1
    assert spec.default_args.owner == "hifzan"
    assert spec.default_args.retries == 3
    assert spec.default_args.retry_delay == timedelta(minutes=2)
    assert spec.default_args.retry_exponential_backoff == 2.0
    assert spec.on_failure == ["log", "alert"]


def test_backoff_true_means_doubling(tmp_path: Path) -> None:
    data = {**MINIMAL, "default_args": {"retry_exponential_backoff": True, "retry_delay": "30s"}}
    spec = load_dag_spec(_write(tmp_path, data))
    assert spec.default_args.retry_exponential_backoff == 2.0
    assert spec.default_args.retry_delay == timedelta(seconds=30)


@pytest.mark.parametrize(
    ("change", "field"),
    [
        ({"dag_id": "Bad-Id"}, "dag_id"),
        ({"schedule": "every day"}, "schedule"),
        ({"timezone": "Mars/Olympus"}, "timezone"),
        ({"tags": []}, "tags"),
        ({"default_args": {"retries": -1}}, "default_args.retries"),
        ({"default_args": {"retry_delay": "soon"}}, "default_args.retry_delay"),
        ({"surprise": 1}, "surprise"),
    ],
)
def test_invalid_yaml_rejected_with_field_named(
    tmp_path: Path, change: dict[str, object], field: str
) -> None:
    data = {**MINIMAL, **change}
    path = _write(tmp_path, data, name=str(data["dag_id"]))
    with pytest.raises(DagSpecError, match=field.replace(".", r"\.")) as exc:
        load_dag_spec(path)
    assert str(path) in str(exc.value)


def test_task_field_named_in_error(tmp_path: Path) -> None:
    data = {**MINIMAL, "tasks": [{"task_id": "one", "callable": "not a path"}]}
    with pytest.raises(DagSpecError, match=r"tasks\.0\.callable"):
        load_dag_spec(_write(tmp_path, data))


def test_short_circuit_codes_must_be_return_codes(tmp_path: Path) -> None:
    task = {**MINIMAL["tasks"][0], "short_circuit_on_return_code": [7]}  # type: ignore[index]
    with pytest.raises(DagSpecError, match="short_circuit_on_return_code"):
        load_dag_spec(_write(tmp_path, {**MINIMAL, "tasks": [task]}))


def test_unknown_dependency_and_cycle_rejected(tmp_path: Path) -> None:
    cb = "e1.orchestration.placeholders.placeholder"
    unknown = {**MINIMAL, "tasks": [{"task_id": "a", "callable": cb, "depends_on": ["ghost"]}]}
    with pytest.raises(DagSpecError, match="unknown tasks"):
        load_dag_spec(_write(tmp_path, unknown))
    cycle = {
        **MINIMAL,
        "tasks": [
            {"task_id": "a", "callable": cb, "depends_on": ["b"]},
            {"task_id": "b", "callable": cb, "depends_on": ["a"]},
        ],
    }
    with pytest.raises(DagSpecError, match="cycle"):
        load_dag_spec(_write(tmp_path, cycle))


def test_schedule_and_assets_are_exclusive(tmp_path: Path) -> None:
    data = {**MINIMAL, "schedule_assets": ["e1/silver/berka"]}
    with pytest.raises(DagSpecError, match="either schedule or schedule_assets"):
        load_dag_spec(_write(tmp_path, data))


def test_dag_id_must_match_file_name(tmp_path: Path) -> None:
    with pytest.raises(DagSpecError, match="must match the file name"):
        load_dag_spec(_write(tmp_path, MINIMAL, name="other_name"))


def test_gold_dag_scheduled_on_two_assets_with_deadline() -> None:
    spec = load_dag_spec(CONFIG_DIR / "e1_gold_daily.yaml")
    assert spec.schedule is None
    assert spec.schedule_assets == ["e1/silver/berka", "e1/silver/fx_rate_daily"]
    assert spec.deadline is not None and spec.deadline.interval == timedelta(hours=2)
    assert spec.leaves() == ["reconcile"]


def test_parse_duration_forms() -> None:
    assert parse_duration("45s") == timedelta(seconds=45)
    assert parse_duration("1d") == timedelta(days=1)
    assert parse_duration(90) == timedelta(seconds=90)
    with pytest.raises(ValueError):
        parse_duration(True)


def test_invoke_checks_return_codes() -> None:
    returns = "e1.orchestration.placeholders.returns"
    assert invoke(returns, {"code": 3}) == 3
    with pytest.raises(RuntimeError, match="code 4"):
        invoke(returns, {"code": 4})
    with pytest.raises(TypeError, match="0-4"):
        invoke(returns, {"code": 9})
    with pytest.raises(TaskCallableError):
        resolve("e1.orchestration.nowhere.fn")
