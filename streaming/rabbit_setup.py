"""Apply streaming/rabbitmq/definitions.json through the RabbitMQ management API.

The definitions hold the alert exchange, the ``alerts.notify`` quorum queue (dead-lettered to
``alerts.dlx`` after 3 deliveries, ADR-029) and ``alerts.dead``. They carry no users, so the
import merges with the broker's existing objects and never replaces credentials.
Re-running is safe: the management API's definitions import is idempotent.

    python -m streaming.rabbit_setup [--url http://localhost:15672]
"""

from __future__ import annotations

import argparse
import json
import logging
import os
from pathlib import Path
from typing import Any

import httpx

log = logging.getLogger("streaming.rabbit_setup")
DEFINITIONS = Path(__file__).parent / "rabbitmq" / "definitions.json"


def load_definitions(path: Path = DEFINITIONS) -> dict[str, Any]:
    data: dict[str, Any] = json.loads(path.read_text())
    if data.get("users") or data.get("permissions"):
        raise ValueError("definitions must not carry users or permissions")
    return data


def apply(url: str, user: str, password: str, definitions: dict[str, Any]) -> None:
    with httpx.Client(base_url=url, auth=(user, password), timeout=30.0) as client:
        client.post("/api/definitions", json=definitions).raise_for_status()
        names = {q["name"] for q in client.get("/api/queues").raise_for_status().json()}
    missing = {q["name"] for q in definitions["queues"]} - names
    if missing:
        raise RuntimeError(f"queues missing after import: {sorted(missing)}")
    log.info("RabbitMQ definitions applied; queues present: %s", sorted(names))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Apply RabbitMQ definitions")
    parser.add_argument("--url", default=os.environ.get("RABBITMQ_URL", "http://localhost:15672"))
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    apply(
        args.url,
        os.environ.get("RABBITMQ_USER", "e1bank"),
        os.environ.get("RABBITMQ_PASSWORD", "e1bank"),
        load_definitions(),
    )
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
