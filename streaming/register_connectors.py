"""Register the Debezium connectors with Kafka Connect, idempotently, and wait until RUNNING.

Each ``streaming/connectors/<name>.json`` file holds ``{"name": ..., "config": {...}}``.
``${NAME}`` and ``${NAME:-default}`` placeholders (upper-case names only) are filled from the
environment at registration time, so no password is stored in the repo; lower-case
placeholders such as the router's ``${routedByValue}`` pass through untouched.
``PUT /connectors/<name>/config`` creates or updates, so reruns converge.

    python -m streaming.register_connectors [--only e1bank-outbox] [--wait-timeout 180]
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import time
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx

log = logging.getLogger("streaming.register_connectors")

CONNECTORS_DIR = Path(__file__).parent / "connectors"
CONNECT = os.environ.get("CONNECT_URL", "http://localhost:8083")
_PLACEHOLDER = re.compile(r"\$\{([A-Z][A-Z0-9_]*)(?::-([^}]*))?\}")
REQUIRED_KEYS = (
    "connector.class",
    "plugin.name",
    "database.hostname",
    "database.dbname",
    "topic.prefix",
    "table.include.list",
    "publication.name",
    "slot.name",
)


class ConnectorError(RuntimeError):
    """A connector could not be registered or did not reach RUNNING."""


@dataclass(frozen=True)
class ConnectorSpec:
    """One connector definition file."""

    name: str
    config: dict[str, str]


def substitute(value: str, env: Mapping[str, str]) -> str:
    """Fill ``${NAME}`` and ``${NAME:-default}`` from ``env``; a name with neither fails."""

    def repl(match: re.Match[str]) -> str:
        name, default = match.group(1), match.group(2)
        if name in env:
            return env[name]
        if default is not None:
            return default
        raise ConnectorError(f"environment variable {name} is not set and has no default")

    return _PLACEHOLDER.sub(repl, value)


def load_specs(
    directory: Path = CONNECTORS_DIR, env: Mapping[str, str] | None = None
) -> list[ConnectorSpec]:
    """Read every connector file, validate required keys and fill placeholders."""
    environ = os.environ if env is None else env
    specs: list[ConnectorSpec] = []
    for path in sorted(directory.glob("*.json")):
        raw: dict[str, Any] = json.loads(path.read_text())
        name, config = raw["name"], raw["config"]
        if path.stem != name:
            raise ConnectorError(f"{path.name}: file name must match connector name {name!r}")
        missing = [key for key in REQUIRED_KEYS if key not in config]
        if missing:
            raise ConnectorError(f"{name}: missing required keys {missing}")
        filled = {key: substitute(str(value), environ) for key, value in config.items()}
        specs.append(ConnectorSpec(name=name, config=filled))
    slots = [s.config["slot.name"] for s in specs]
    if len(slots) != len(set(slots)):
        raise ConnectorError(f"replication slot names must be unique: {slots}")
    prefixes = [s.config["topic.prefix"] for s in specs]
    if len(prefixes) != len(set(prefixes)):
        raise ConnectorError(f"topic.prefix values must be unique: {prefixes}")
    return specs


def register(client: httpx.Client, spec: ConnectorSpec) -> None:
    """Create or update one connector (idempotent)."""
    response = client.put(f"/connectors/{spec.name}/config", json=spec.config)
    if response.status_code not in (200, 201):
        raise ConnectorError(f"{spec.name}: HTTP {response.status_code}: {response.text}")
    log.info("%s %s", "created" if response.status_code == 201 else "updated", spec.name)


def connector_state(status: Mapping[str, Any]) -> str:
    """Overall state: FAILED if anything failed, RUNNING only when connector and tasks run."""
    states = [status.get("connector", {}).get("state", "UNASSIGNED")]
    tasks = status.get("tasks", [])
    states += [task.get("state", "UNASSIGNED") for task in tasks]
    if "FAILED" in states:
        return "FAILED"
    if tasks and all(state == "RUNNING" for state in states):
        return "RUNNING"
    return "PENDING"


def wait_running(client: httpx.Client, name: str, timeout_s: float = 180.0) -> None:
    """Poll the connector status until RUNNING; raise with the task trace on FAILED or timeout."""
    deadline = time.monotonic() + timeout_s
    last: Mapping[str, Any] = {}
    while time.monotonic() < deadline:
        response = client.get(f"/connectors/{name}/status")
        if response.status_code == 200:
            last = response.json()
            state = connector_state(last)
            if state == "RUNNING":
                log.info("%s RUNNING", name)
                return
            if state == "FAILED":
                traces = [t.get("trace", "") for t in last.get("tasks", []) if t.get("trace")]
                raise ConnectorError(f"{name} FAILED: {traces or last}")
        time.sleep(2)
    raise ConnectorError(f"{name} not RUNNING after {timeout_s:.0f}s: {last}")


def register_all(
    connect_url: str = CONNECT,
    only: str | None = None,
    wait_timeout_s: float = 180.0,
) -> list[str]:
    """Register every connector (or one) and wait for each to run. Returns the names."""
    specs = [s for s in load_specs() if only is None or s.name == only]
    if not specs:
        raise ConnectorError(f"no connector named {only!r}")
    with httpx.Client(base_url=connect_url, timeout=30) as client:
        for spec in specs:
            register(client, spec)
        for spec in specs:
            wait_running(client, spec.name, wait_timeout_s)
    return [s.name for s in specs]


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--connect-url", default=CONNECT)
    parser.add_argument("--only", default=None, help="register just this connector")
    parser.add_argument("--wait-timeout", type=float, default=180.0)
    args = parser.parse_args()
    register_all(args.connect_url, args.only, args.wait_timeout)
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
