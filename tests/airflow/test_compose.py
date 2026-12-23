"""Static checks on the Airflow platform files; run in the main CI without Airflow."""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import pytest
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


_VAR = re.compile(r"\$\{([A-Z0-9_]+)(?::-((?:[^${}]|\$\{[^}]*\})*))?\}")


def interpolate(value: str, env: dict[str, str]) -> str:
    """Compose's ``${NAME}`` / ``${NAME:-default}`` (defaults may nest one level)."""

    def repl(m: re.Match[str]) -> str:
        if env.get(m.group(1)):
            return env[m.group(1)]
        return interpolate(m.group(2) or "", env)

    return _VAR.sub(repl, value)


def _env_example() -> dict[str, str]:
    pairs = (
        line.split("=", 1)
        for line in (ROOT / ".env.example").read_text().splitlines()
        if line and not line.startswith("#")
    )
    return {k: v for k, v in pairs}


@pytest.mark.parametrize("env_file", ["none", "example"])
def test_callables_reach_the_compose_database(env_file: str) -> None:
    # V2: .env's E1BANK_DSN says localhost, which in a container is the container itself; the
    # compose environment (which wins over env_file) points the callables at the postgres service.
    env = {} if env_file == "none" else _env_example()
    if env:
        assert "@localhost:" in env["E1BANK_DSN"]  # the host-side value the override replaces
    for name in ("airflow-scheduler", "airflow-dag-processor", "airflow-triggerer"):
        raw = _compose()["services"][name]["environment"]["E1BANK_DSN"]
        assert interpolate(raw, env) == "postgresql://e1bank:e1bank@postgres:5432/e1bank", name
    raw = _compose()["services"]["airflow-scheduler"]["environment"]["E1BANK_DSN"]
    other = {**env, "AIRFLOW_E1BANK_DSN": "postgresql://u:p@db.example:5432/e1bank"}
    assert interpolate(raw, other) == "postgresql://u:p@db.example:5432/e1bank"


@pytest.mark.parametrize("env_file", ["none", "example"])
def test_analytics_dag_reads_and_writes_the_compose_database(env_file: str) -> None:
    # .env may set INSPECT_DSN / ASSIST_DSN for the host (localhost); the containers must not
    # inherit them, like E1BANK_DSN above.
    env = (
        {}
        if env_file == "none"
        else {**_env_example(), "ASSIST_DSN": "postgresql://x@localhost:5432/e1bank"}
    )
    common = _compose()["services"]["airflow-scheduler"]["environment"]
    assert interpolate(common["INSPECT_DSN"], env) == (
        "postgresql://e1bank:e1bank@postgres:5432/e1bank"
    )
    # A6: the writes go through the restricted role, not the database owner
    assert interpolate(common["ASSIST_DSN"], env) == (
        "postgresql://assist_writer:assist_writer@postgres:5432/e1bank"
    )
    other = {**env, "AIRFLOW_ASSIST_DSN": "postgresql://w:p@db.example:5432/e1bank"}
    assert interpolate(common["ASSIST_DSN"], other) == "postgresql://w:p@db.example:5432/e1bank"


def test_writer_password_agrees_with_the_example() -> None:
    # The role airflow-init creates gets ASSIST_WRITER_PASSWORD; ASSIST_DSN logs in with it.
    example = _env_example()["ASSIST_WRITER_PASSWORD"]
    common = _compose()["services"]["airflow-scheduler"]["environment"]
    assert interpolate(common["ASSIST_WRITER_PASSWORD"], {}) == example
    assert f":{example}@" in interpolate(common["ASSIST_DSN"], {})
    changed = {"ASSIST_WRITER_PASSWORD": "s3cret"}
    assert ":s3cret@" in interpolate(common["ASSIST_DSN"], changed)


def test_init_migrates_then_grants_the_writer_role() -> None:
    # A6: airflow-init runs the e1bank migrations as the owner, then creates and grants the role
    # ASSIST_DSN connects as; skipped when Airflow is started without the e1bank database.
    init = _compose()["services"]["airflow-init"]
    script = "\n".join(init["command"])
    upgrade = script.index("engine db upgrade")
    grant = script.index(
        "de-assist db grant-writer --role assist_writer --password-env ASSIST_WRITER_PASSWORD"
        " --execute"
    )
    assert upgrade < grant
    assert script.index("airflow pools import") < upgrade
    assert init["environment"]["ASSIST_WRITER_PASSWORD"]
    postgres = init["depends_on"]["postgres"]
    assert postgres == {"condition": "service_healthy", "required": False}
    assert init["depends_on"]["airflow-db"]["condition"] == "service_healthy"


def test_no_unused_airflow_connections() -> None:
    # The callables read E1BANK_DSN and the URLs in their pipeline specs, never Airflow
    # connections, so .env.example declares none.
    assert "AIRFLOW_CONN_" not in (ROOT / ".env.example").read_text()


def test_dld_landing_mounted_where_the_callable_reads() -> None:
    # V1: e1_dld_daily reads E1_DLD_LANDING, else <repo>/data/landing/dld; in the image the
    # repo is /opt/repo. Mount and variable agree, and the mount is writable (files are archived).
    scheduler = _compose()["services"]["airflow-scheduler"]
    target = scheduler["environment"]["E1_DLD_LANDING"]
    assert target == "/opt/repo/data/landing/dld"
    assert f"./data/landing/dld:{target}" in scheduler["volumes"]
    assert (ROOT / "data" / "landing" / "dld").is_dir()


def _dockerfile_copies() -> set[str]:
    """Sources the Airflow image copies into /opt/repo (WORKDIR /opt/repo)."""
    sources: set[str] = set()
    for line in (ROOT / "airflow" / "Dockerfile").read_text().splitlines():
        parts = line.split()
        if parts[:1] == ["COPY"]:
            args = [p for p in parts[1:] if not p.startswith("--")]
            sources.update(a.rstrip("/") for a in args[:-1])
    return sources


def _repo_paths_callables_read() -> set[str]:
    """Top-level repo entries the DAG callables resolve relative to the package."""
    from de_core.state import migrate
    from e1.p1 import fx, gold_dims
    from e1.p2 import berka
    from e1.p2 import common as p2
    from e1.p5 import common as p5

    paths = [
        p2.SPECS,
        berka.P1_PIPELINE,
        gold_dims.SQL_DIR,
        fx.SQL_DIR,
        p5.SPECS,
        p5.SQL,
        migrate.ALEMBIC_INI,
        migrate.REPO_ROOT / "migrations",
    ]
    for spec in p2.SPECS.glob("*/pipeline.yaml"):
        for gold in yaml.safe_load(spec.read_text()).get("gold") or []:
            paths += [ROOT / gold[k] for k in ("ddl", "build") if k in gold]
    tops = {p.resolve().relative_to(ROOT).parts[0] for p in paths}
    # de_assist: e1_analytics_daily runs de_assist.cli.scheduled_recipes
    return tops | {"pyproject.toml", "de_core", "e1", "de_assist"}


def test_image_contains_what_the_callables_read() -> None:
    # V1: the callables find specs/ and sql/ next to the package (Path(__file__).parents[2]).
    needed = _repo_paths_callables_read()
    assert {"specs", "sql", "alembic.ini", "migrations"} <= needed
    missing = needed - _dockerfile_copies()
    assert not missing, f"airflow/Dockerfile does not copy {sorted(missing)}"


def test_image_installs_the_repo_in_place() -> None:
    # A plain install puts e1 in site-packages, where parents[2] is not the repo; editable keeps
    # e1/ and de_core/ under /opt/repo next to specs/ and sql/.
    dockerfile = (ROOT / "airflow" / "Dockerfile").read_text()
    assert "WORKDIR /opt/repo" in dockerfile
    assert "pip install --no-cache-dir -e /opt/repo" in dockerfile
