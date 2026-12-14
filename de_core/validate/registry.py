"""Rule registry: ``quality.yaml`` profile rules and inline column rules in ``ctl.quality_rule``.

``engine config apply`` writes the inline column shorthands (``rules: [non_negative]``) as
plain pass predicates on target columns. The profile adds its rules next to them: one row per
rule and entity, ``rule_id = <pipeline>.<id>`` (``<pipeline>.<id>@<entity>`` when a rule names
several entities), with the full rule stored as JSON in ``expression`` so a run rebuilds it
exactly from ``ctl`` alone. Applying a profile replaces only the profile's own rows.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

import psycopg

from de_core.errors import ConfigError
from de_core.validate.models import Layer, QualityProfile, QualityRule


@dataclass(frozen=True)
class RegisteredRule:
    """A rule as stored in ``ctl.quality_rule``."""

    rule_id: str
    rule: QualityRule


def _rows(pipeline_id: str, profile: QualityProfile, entities: list[str]) -> list[RegisteredRule]:
    rows: list[RegisteredRule] = []
    for rule in profile.rules:
        targets = rule.entities(entities)
        many = len(targets) > 1 or rule.entity == "*"
        for entity in targets:
            rid = f"{pipeline_id}.{rule.id}" + (f"@{entity}" if many else "")
            rows.append(RegisteredRule(rid, rule.for_entity(entity)))
    return rows


def apply_profile(
    conn: psycopg.Connection[Any], pipeline_id: str, profile: QualityProfile
) -> list[RegisteredRule]:
    """Replace the profile rows of ``pipeline_id`` in ``ctl.quality_rule``; returns them."""
    if profile.pipeline != pipeline_id:
        raise ConfigError(
            f"quality profile is for {profile.pipeline!r}, not pipeline {pipeline_id!r}"
        )
    entities = [
        r[0]
        for r in conn.execute(
            "SELECT entity FROM ctl.pipeline_entity WHERE pipeline_id = %s ORDER BY entity",
            (pipeline_id,),
        ).fetchall()
    ]
    if not entities:
        raise ConfigError(f"pipeline {pipeline_id!r} has no entities: run engine config apply")
    rows = _rows(pipeline_id, profile, entities)
    with conn.transaction():
        conn.execute(
            "DELETE FROM ctl.quality_rule WHERE pipeline_id = %s AND left(expression, 1) = '{'",
            (pipeline_id,),
        )
        for reg in rows:
            r = reg.rule
            conn.execute(
                "INSERT INTO ctl.quality_rule"
                " (rule_id, pipeline_id, entity, kind, expression, severity, action, enabled)"
                " VALUES (%s, %s, %s, %s, %s, %s, %s, true)",
                (
                    reg.rule_id,
                    pipeline_id,
                    r.entity,
                    r.kind,
                    r.model_dump_json(exclude_defaults=True),
                    r.severity,
                    r.action,
                ),
            )
    return rows


def _inline(
    rule_id: str, entity: str, kind: str, expression: str, severity: str, action: str
) -> QualityRule:
    """An inline column rule (plain pass predicate on target columns) as a target-layer rule."""
    short = rule_id.rsplit(".", 2)
    rid = "_".join(short[-2:]) if len(short) >= 2 else rule_id
    data: dict[str, Any] = {
        "id": "".join(ch if ch.isalnum() or ch == "_" else "_" for ch in rid).lstrip("_")
        or "inline",
        "entity": entity,
        "severity": severity,
        "action": action,
        "layer": "target",
    }
    if kind == "unique":
        data |= {"kind": "unique", "columns": [c.strip().strip('"') for c in expression.split(",")]}
    else:
        data |= {"kind": "cross_column", "check": expression}
    if not data["id"][0].isalpha():
        data["id"] = "R" + data["id"]
    return QualityRule.model_validate(data)


def load_rules(
    conn: psycopg.Connection[Any], pipeline_id: str, entity: str, *, layer: Layer | None = "source"
) -> list[RegisteredRule]:
    """Enabled rules of one entity from ``ctl.quality_rule`` (``layer=None`` for all)."""
    rows = conn.execute(
        "SELECT rule_id, entity, kind, expression, severity, action FROM ctl.quality_rule"
        " WHERE pipeline_id = %s AND entity = %s AND enabled ORDER BY rule_id",
        (pipeline_id, entity),
    ).fetchall()
    out: list[RegisteredRule] = []
    for rule_id, ent, kind, expression, severity, action in rows:
        if expression.startswith("{"):
            rule = QualityRule.model_validate(json.loads(expression))
        else:
            rule = _inline(rule_id, ent, kind, expression, severity, action)
        if layer is None or rule.layer == layer:
            out.append(RegisteredRule(rule_id, rule))
    return out
