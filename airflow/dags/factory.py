"""DAG factory entry point: one Airflow DAG per YAML file in the E1 DAG config folder.

The folder is ``E1_DAG_CONFIG_DIR`` if set, else ``airflow/config/dags`` in the repo, else the
compose mount ``/opt/airflow/e1config/dags``. Builder code: ``e1.orchestration.airflow_factory``.
"""

from __future__ import annotations

import os
from pathlib import Path

from e1.orchestration.airflow_factory import build_dags


def _config_dir() -> Path:
    env = os.environ.get("E1_DAG_CONFIG_DIR")
    if env:
        return Path(env)
    candidates = [
        Path(__file__).resolve().parents[1] / "config" / "dags",
        Path("/opt/airflow/e1config/dags"),
    ]
    return next((c for c in candidates if c.is_dir()), candidates[0])


# Airflow discovers DAG objects in module globals.
globals().update(build_dags(_config_dir()))
