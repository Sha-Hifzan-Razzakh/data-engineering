"""DAG integrity: every DAG file imports, has no cycles, and carries tags and an owner.

Needs Airflow installed, so it runs in the `airflow` workflow and is skipped in the main CI.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

# The repo's airflow/ folder is importable as a namespace package, so probe the SDK.
pytest.importorskip("airflow.sdk")

DAGS_DIR = Path(__file__).resolve().parents[2] / "airflow" / "dags"


def _dagbag_class() -> Any:
    try:
        from airflow.dag_processing.dagbag import DagBag
    except ImportError:  # older 3.x layout
        from airflow.models.dagbag import DagBag
    return DagBag


@pytest.fixture(scope="module")
def dagbag() -> Any:
    # Examples are off via AIRFLOW__CORE__LOAD_EXAMPLES; 3.4 dropped the include_examples argument.
    return _dagbag_class()(dag_folder=str(DAGS_DIR))


def test_every_dag_file_imports(dagbag: Any) -> None:
    assert dagbag.import_errors == {}


def test_dags_found(dagbag: Any) -> None:
    assert "e1_platform_smoke" in dagbag.dags


def _assert_acyclic(dag: Any) -> None:
    state: dict[str, int] = {}  # 1 = on the current path, 2 = done

    def visit(task: Any) -> None:
        state[task.task_id] = 1
        for child in task.downstream_list:
            assert state.get(child.task_id) != 1, f"cycle in {dag.dag_id} at {child.task_id}"
            if child.task_id not in state:
                visit(child)
        state[task.task_id] = 2

    for task in dag.tasks:
        if task.task_id not in state:
            visit(task)


def test_no_cycles(dagbag: Any) -> None:
    for dag in dagbag.dags.values():
        _assert_acyclic(dag)


def test_every_dag_has_tags_and_owner(dagbag: Any) -> None:
    for dag_id, dag in dagbag.dags.items():
        assert dag.tags, f"{dag_id} has no tags"
        for task in dag.tasks:
            assert task.owner and task.owner != "airflow", f"{dag_id}.{task.task_id} has no owner"
