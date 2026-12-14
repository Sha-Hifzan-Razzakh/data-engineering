"""Register the outbox event contracts (Avro) in the schema registry with BACKWARD compatibility.

One subject per event type on ``e1bank.events.account``, named with the topic-record-name
strategy (``<topic>-<namespace>.<record>``), so the topic can carry three record types.
``--verify-incompatible`` proves the registry refuses a breaking change: it checks, then tries
to register, a version that adds a required field without a default.

    python -m streaming.register_schemas [--verify-incompatible]
"""

from __future__ import annotations

import argparse
import copy
import json
import logging
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx

log = logging.getLogger("streaming.register_schemas")

SCHEMAS_DIR = Path(__file__).parent / "schemas"
REGISTRY = os.environ.get("SCHEMA_REGISTRY_URL", "http://localhost:8081")
EVENTS_TOPIC = "e1bank.events.account"
COMPATIBILITY = "BACKWARD"
CONTENT_TYPE = "application/vnd.schemaregistry.v1+json"


class SchemaError(RuntimeError):
    """A schema could not be registered, or the registry accepted a breaking change."""


@dataclass(frozen=True)
class EventSchema:
    """One Avro event contract."""

    event_type: str
    schema: dict[str, Any]

    @property
    def full_name(self) -> str:
        return f"{self.schema['namespace']}.{self.schema['name']}"

    def subject(self, topic: str = EVENTS_TOPIC) -> str:
        return f"{topic}-{self.full_name}"


OUTBOX_NAMESPACE = "e1bank.events"


def load_schemas(directory: Path = SCHEMAS_DIR) -> list[EventSchema]:
    """Read the outbox event ``.avsc`` files; the file name must match the record name.

    Only schemas in the ``e1bank.events`` namespace are outbox events. Other schemas in the
    folder (for example ``coinbase_trade.avsc``, namespace ``e1bank.market``) belong to other
    producers and register their own subjects, so they are skipped here.
    """
    schemas: list[EventSchema] = []
    for path in sorted(directory.glob("*.avsc")):
        schema: dict[str, Any] = json.loads(path.read_text())
        if schema.get("namespace") != OUTBOX_NAMESPACE:
            continue
        if schema.get("type") != "record" or schema.get("name") != path.stem:
            raise SchemaError(f"{path.name}: expected a record named {path.stem}")
        schemas.append(EventSchema(event_type=path.stem, schema=schema))
    return schemas


def breaking_variant(schema: dict[str, Any]) -> dict[str, Any]:
    """A BACKWARD-incompatible version: a new required field with no default."""
    variant = copy.deepcopy(schema)
    variant["fields"] = [*variant["fields"], {"name": "breaking_required_field", "type": "string"}]
    return variant


def _body(schema: dict[str, Any]) -> dict[str, str]:
    return {"schemaType": "AVRO", "schema": json.dumps(schema, separators=(",", ":"))}


def register(client: httpx.Client, event: EventSchema) -> int:
    """Set BACKWARD on the subject and register the schema (idempotent). Returns the schema id."""
    subject = event.subject()
    cfg = client.put(f"/config/{subject}", json={"compatibility": COMPATIBILITY})
    if cfg.status_code != 200:
        raise SchemaError(f"{subject}: setting compatibility failed: {cfg.text}")
    response = client.post(f"/subjects/{subject}/versions", json=_body(event.schema))
    if response.status_code != 200:
        raise SchemaError(f"{subject}: HTTP {response.status_code}: {response.text}")
    schema_id = int(response.json()["id"])
    log.info("registered %s as id %s", subject, schema_id)
    return schema_id


def verify_incompatible_refused(client: httpx.Client, event: EventSchema) -> None:
    """Fail unless the registry rejects a breaking change to this subject."""
    subject = event.subject()
    variant = _body(breaking_variant(event.schema))
    check = client.post(f"/compatibility/subjects/{subject}/versions/latest", json=variant)
    if check.status_code != 200 or check.json().get("is_compatible") is not False:
        raise SchemaError(f"{subject}: breaking change not flagged: {check.text}")
    attempt = client.post(f"/subjects/{subject}/versions", json=variant)
    if attempt.status_code != 409:
        raise SchemaError(
            f"{subject}: registry accepted a breaking change (HTTP {attempt.status_code})"
        )
    log.info("%s refuses a breaking change, as it should", subject)


def latest_schema(client: httpx.Client, event_type: str) -> dict[str, Any]:
    """The latest registered schema for an event type (used by smoke tests and consumers)."""
    event = next(e for e in load_schemas() if e.event_type == event_type)
    response = client.get(f"/subjects/{event.subject()}/versions/latest")
    response.raise_for_status()
    loaded: dict[str, Any] = json.loads(response.json()["schema"])
    return loaded


def register_all(registry_url: str = REGISTRY, verify: bool = False) -> dict[str, int]:
    """Register every event schema; optionally prove breaking changes are refused."""
    ids: dict[str, int] = {}
    with httpx.Client(
        base_url=registry_url, timeout=30, headers={"Content-Type": CONTENT_TYPE}
    ) as client:
        for event in load_schemas():
            ids[event.event_type] = register(client, event)
        if verify:
            for event in load_schemas():
                verify_incompatible_refused(client, event)
    return ids


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--registry-url", default=REGISTRY)
    parser.add_argument("--verify-incompatible", action="store_true")
    args = parser.parse_args()
    register_all(args.registry_url, args.verify_incompatible)
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
