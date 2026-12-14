"""Static checks on the Airflow platform files; run in the main CI without Airflow."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[2]


def _compose() -> dict[str, Any]:
    data: dict[str, Any] = yaml.safe_load((ROOT / "docker-compose.airflow.yml").read_text())
    return data


def test_airflow3_service_set_present() -> None:
    services = set(_compose()["services"])
    expected = {
        "airflow-db",
        "airflow-init",
        "airflow-apiserver",
        "airflow-scheduler",
        "airflow-dag-processor",
        "airflow-triggerer",
        "marquez-db",
        "marquez",
        "marquez-web",
    }
    assert expected <= services


def test_local_executor_and_openlineage_transport() -> None:
    env = _compose()["services"]["airflow-scheduler"]["environment"]
    assert env["AIRFLOW__CORE__EXECUTOR"] == "LocalExecutor"
    transport = json.loads(env["AIRFLOW__OPENLINEAGE__TRANSPORT"])
    assert transport["type"] == "http"
    assert transport["url"] == "http://marquez:5000"
    assert env["AIRFLOW__OPENLINEAGE__NAMESPACE"] == "e1_bank"


def test_services_wait_for_init() -> None:
    services = _compose()["services"]
    for name in (
        "airflow-apiserver",
        "airflow-scheduler",
        "airflow-dag-processor",
        "airflow-triggerer",
    ):
        cond = services[name]["depends_on"]["airflow-init"]["condition"]
        assert cond == "service_completed_successfully", name


def test_pools_match_spec() -> None:
    pools = json.loads((ROOT / "airflow" / "config" / "pools.json").read_text())
    assert {name: p["slots"] for name, p in pools.items()} == {
        "cfpb_api": 2,
        "fdic_api": 2,
        "ecb_api": 1,
        "dubai_pulse_api": 1,
    }


def test_init_imports_pools() -> None:
    script = "\n".join(_compose()["services"]["airflow-init"]["command"])
    assert "airflow pools import /opt/airflow/e1config/pools.json" in script


def test_connection_names_documented() -> None:
    env_example = (ROOT / ".env.example").read_text()
    for conn in ("E1BANK_POSTGRES", "CFPB_API", "FDIC_API", "ECB_API", "DUBAI_PULSE_API"):
        assert f"AIRFLOW_CONN_{conn}=" in env_example
