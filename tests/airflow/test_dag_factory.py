"""DAG factory tests; need Airflow, so they run in the `airflow` workflow."""

from __future__ import annotations

import shutil
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("airflow.sdk")

from e1.orchestration.airflow_factory import (
    PUBLISH_TASK_ID,
    build_dags,
    quality_gate,
)

CONFIG_DIR = Path(__file__).resolve().parents[2] / "airflow" / "config" / "dags"


@pytest.fixture(scope="module")
def dags() -> dict[str, Any]:
    return build_dags(CONFIG_DIR)


def test_each_yaml_yields_a_dag(dags: dict[str, Any]) -> None:
    assert set(dags) == {p.stem for p in CONFIG_DIR.glob("*.yaml")}


def test_expected_tasks_retries_pools_tags(dags: dict[str, Any]) -> None:
    cfpb = dags["e1_cfpb_daily"]
    assert {t.task_id for t in cfpb.tasks} == {
        "load",
        "load_quality_gate",
        "build_gold",
        PUBLISH_TASK_ID,
    }
    extract = cfpb.get_task("load")
    assert extract.retries == 3
    assert extract.retry_exponential_backoff == 2.0
    assert extract.pool == "cfpb_api"
    assert extract.owner == "hifzan"
    assert extract.priority_weight == 5
    assert extract.execution_timeout is not None
    assert "cfpb" in cfpb.tags
    assert cfpb.max_active_runs == 3


def test_dynamic_mapping_per_entity(dags: dict[str, Any]) -> None:
    refresh = dags["e1_fdic_weekly"].get_task("refresh")
    assert type(refresh).__name__ == "MappedOperator"


def test_berka_and_ecb_dags_use_the_real_callables(dags: dict[str, Any]) -> None:
    berka = dags["e1_berka_daily"]
    assert {t.task_id for t in berka.tasks} == {
        "replay_advance",
        "p1_engine",
        "p1_engine_quality_gate",
        PUBLISH_TASK_ID,
    }
    advance, engine = berka.get_task("replay_advance"), berka.get_task("p1_engine")
    assert advance.op_kwargs["dotted"] == "e1.p2.berka.advance_replay"
    assert engine.op_kwargs["dotted"] == "e1.p2.berka.run_p1_engine"
    assert {t.task_id for t in engine.upstream_list} == {"replay_advance"}
    publish = berka.get_task(PUBLISH_TASK_ID)
    assert {t.task_id for t in publish.upstream_list} == {"p1_engine_quality_gate"}

    ecb = dags["e1_ecb_rates"]
    assert {t.task_id for t in ecb.tasks} == {
        "load_rates",
        "load_rates_quality_gate",
        PUBLISH_TASK_ID,
    }
    load = ecb.get_task("load_rates")
    assert load.op_kwargs["dotted"] == "e1.p2.ecb.load_rates"
    assert load.pool == "ecb_api"
    assert [a.uri for a in ecb.get_task(PUBLISH_TASK_ID).outlets] == ["e1/silver/fx_rate_daily"]


def test_task_groups(dags: dict[str, Any]) -> None:
    gold = dags["e1_gold_daily"]
    assert "gold.build_facts" in gold.task_ids
    assert "reconcile" in gold.task_ids


def test_gate_sits_between_load_and_publish(dags: dict[str, Any]) -> None:
    dag = dags["e1_cfpb_daily"]
    gate = dag.get_task("load_quality_gate")
    assert {t.task_id for t in gate.upstream_list} == {"load"}
    assert {t.task_id for t in gate.downstream_list} == {"build_gold"}
    publish = dag.get_task(PUBLISH_TASK_ID)
    assert {t.task_id for t in publish.upstream_list} == {"build_gold"}


def test_publish_task_emits_the_asset(dags: dict[str, Any]) -> None:
    publish = dags["e1_berka_daily"].get_task(PUBLISH_TASK_ID)
    assert [a.uri for a in publish.outlets] == ["e1/silver/berka"]


def test_gold_dag_scheduled_on_the_two_assets(dags: dict[str, Any]) -> None:
    timetable = dags["e1_gold_daily"].timetable
    assert type(timetable).__name__ == "AssetTriggeredTimetable"
    uris = {asset.uri for asset in timetable.asset_condition.objects}
    assert uris == {"e1/silver/berka", "e1/silver/fx_rate_daily"}


def test_gold_dag_uses_the_real_callables(dags: dict[str, Any]) -> None:
    gold = dags["e1_gold_daily"]
    dotted = {
        t.task_id: t.op_kwargs["dotted"]
        for t in gold.tasks
        if "dotted" in (getattr(t, "op_kwargs", None) or {})
    }
    assert dotted["gold.build_dimensions"] == "e1.p2.gold.build_dimensions"
    assert dotted["gold.build_facts"] == "e1.p2.gold.build_facts"
    assert dotted["reconcile"] == "e1.p2.gold.reconcile"
    assert not any("placeholders" in d for d in dotted.values())
    facts = gold.get_task("gold.build_facts")
    assert {t.task_id for t in facts.upstream_list} == {"gold.build_dimensions"}


def test_cron_dags_use_data_interval_timetable(dags: dict[str, Any]) -> None:
    assert type(dags["e1_cfpb_daily"].timetable).__name__ == "CronDataIntervalTimetable"


def test_gold_dag_has_deadline(dags: dict[str, Any]) -> None:
    deadline = dags["e1_gold_daily"].deadline
    assert deadline, "DeadlineAlert expected on Airflow 3.1+"


def test_analytics_dag_runs_the_scheduled_recipes_after_the_daily_loads(
    dags: dict[str, Any],
) -> None:
    dag = dags["e1_analytics_daily"]
    assert type(dag.timetable).__name__ == "CronDataIntervalTimetable"
    # no assets to publish
    assert {t.task_id for t in dag.tasks} == {"scheduled_recipes", "prune_recipe_runs"}
    task = dag.get_task("scheduled_recipes")
    assert task.op_kwargs == {
        "dotted": "de_assist.cli.scheduled_recipes",
        "params": {"triggered_by": "airflow"},
    }
    assert task.retries == 3 and task.owner == "hifzan"
    assert task.execution_timeout is not None
    prune = dag.get_task("prune_recipe_runs")
    assert prune.op_kwargs == {
        "dotted": "de_assist.cli.prune_recipe_runs",
        "params": {"older_than_days": 90, "execute": True},
    }
    # A5: pruning runs after the recipes, and only when they succeeded
    assert prune.upstream_task_ids == {"scheduled_recipes"}
    assert str(prune.trigger_rule) in ("all_success", "TriggerRule.ALL_SUCCESS")
    assert {"assist", "analytics"} <= set(dag.tags)


def test_new_yaml_in_temp_dir_yields_dag_without_code_change(tmp_path: Path) -> None:
    shutil.copy(CONFIG_DIR / "e1_cfpb_daily.yaml", tmp_path / "e1_cfpb_daily.yaml")
    (tmp_path / "e1_test_source.yaml").write_text(
        "dag_id: e1_test_source\n"
        "schedule: '0 2 * * *'\n"
        "start_date: 2026-09-01\n"
        "tags: [e1, test]\n"
        "tasks:\n"
        "  - task_id: pull\n"
        "    callable: e1.orchestration.placeholders.placeholder\n"
        "publishes: [e1/silver/test]\n"
    )
    built = build_dags(tmp_path)
    assert set(built) == {"e1_cfpb_daily", "e1_test_source"}
    assert {t.task_id for t in built["e1_test_source"].tasks} == {"pull", PUBLISH_TASK_ID}


class _TI:
    dag_id = "e1_test"

    def __init__(self, value: Any) -> None:
        self.value = value

    def xcom_pull(self, task_ids: str) -> Any:
        return self.value


@pytest.mark.parametrize(
    ("pulled", "expected"),
    [
        (0, True),
        (1, True),
        (2, True),
        (3, False),
        ([0, 1, 0], True),
        ([0, 3, 0], False),
        (None, True),
    ],
)
def test_gate_closes_on_code_3(pulled: Any, expected: bool) -> None:
    assert quality_gate("load_silver", [3], _TI(pulled)) is expected


def test_code_3_skips_gold_publish(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """End to end: a load returning 3 skips the publish step, so the gold DAG isn't triggered."""
    # dag.test() re-parses the DAG folder; point the factory at this temp config so the test
    # DAG is serialized like a real one.
    monkeypatch.setenv("E1_DAG_CONFIG_DIR", str(tmp_path))
    (tmp_path / "e1_gate_check.yaml").write_text(
        "dag_id: e1_gate_check\n"
        "start_date: 2026-09-01\n"
        "tags: [e1, test]\n"
        "default_args: {retries: 0}\n"
        "tasks:\n"
        "  - task_id: load\n"
        "    callable: e1.orchestration.placeholders.returns\n"
        "    params: {code: 3}\n"
        "    short_circuit_on_return_code: [3]\n"
        "publishes: [e1/silver/gate_check]\n"
    )
    dag = build_dags(tmp_path)["e1_gate_check"]
    run = dag.test()
    states = {ti.task_id: str(ti.state) for ti in run.get_task_instances()}
    assert states["load"].endswith("success")
    assert states[PUBLISH_TASK_ID].endswith("skipped")
