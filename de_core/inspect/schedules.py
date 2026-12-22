"""Schedules: the DAG YAML files in ``airflow/config/dags/`` and which pipeline each DAG runs.

Read with ``yaml.safe_load`` (no Airflow, no validation: the DAG tests own that). A DAG
scheduled on assets has ``schedule: null`` and lists them in ``schedule_assets``.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml

#: Pipeline id -> the DAG that runs it.
PIPELINE_DAGS: dict[str, str] = {
    "e1_p1_core_banking": "e1_berka_daily",
    "e1_p2_cfpb": "e1_cfpb_daily",
    "e1_p2_dld": "e1_dld_daily",
    "e1_p2_fdic": "e1_fdic_weekly",
}

DAGS_DIR = Path("airflow") / "config" / "dags"


def _str_list(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, list | tuple):
        return [str(v) for v in value]
    return [str(value)]


def _dag(doc: dict[str, Any]) -> dict[str, Any]:
    dag_id = str(doc.get("dag_id"))
    tasks = [
        {
            "task_id": str(t.get("task_id")),
            "callable": t.get("callable"),
            "depends_on": _str_list(t.get("depends_on")),
        }
        for t in doc.get("tasks") or []
        if isinstance(t, dict)
    ]
    assets = doc.get("schedule_assets")
    return {
        "dag_id": dag_id,
        "description": doc.get("description"),
        "schedule": None if doc.get("schedule") is None else str(doc["schedule"]),
        "schedule_assets": _str_list(assets) if assets is not None else None,
        "timezone": doc.get("timezone"),
        "tags": _str_list(doc.get("tags")),
        "tasks": tasks,
        "pipelines": sorted(p for p, d in PIPELINE_DAGS.items() if d == dag_id),
    }


def load_dags(repo_root: Path) -> list[dict[str, Any]]:
    """Every DAG file, sorted by ``dag_id``; unreadable files are skipped."""
    folder = repo_root / DAGS_DIR
    out = []
    for path in sorted(folder.glob("*.yaml")) if folder.is_dir() else []:
        try:
            doc = yaml.safe_load(path.read_text(encoding="utf-8"))
        except (OSError, yaml.YAMLError):
            continue
        if isinstance(doc, dict) and doc.get("dag_id"):
            out.append(_dag(doc))
    return sorted(out, key=lambda d: d["dag_id"])


def list_schedules(repo_root: Path) -> dict[str, Any]:
    """``GET /schedules``."""
    return {"items": load_dags(repo_root)}


def schedule_for(repo_root: Path, pipeline_id: str) -> dict[str, Any] | None:
    """``{"dag_id", "schedule", "timezone"}`` of the pipeline's DAG, or None."""
    dag_id = PIPELINE_DAGS.get(pipeline_id)
    if dag_id is None:
        return None
    for dag in load_dags(repo_root):
        if dag["dag_id"] == dag_id:
            return {"dag_id": dag_id, "schedule": dag["schedule"], "timezone": dag["timezone"]}
    return {"dag_id": dag_id, "schedule": None, "timezone": None}
