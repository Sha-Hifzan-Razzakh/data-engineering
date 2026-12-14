"""Column-level rule shorthands from ``pipeline.yaml`` turned into ``ctl.quality_rule`` rows.

The full rule registry (``quality.yaml`` profiles) arrives in PR-07; this covers the
shorthands a column can carry inline, such as ``rules: [non_negative]``.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

from psycopg import sql

from de_core.errors import ConfigError

_CALL = re.compile(r"^(?P<name>[a-z_][a-z0-9_]*)(?:\((?P<args>.*)\))?$")


@dataclass(frozen=True)
class RuleRow:
    """One ``ctl.quality_rule`` row."""

    rule_id: str
    entity: str
    kind: str
    expression: str
    severity: str
    action: str


def _col(column: str) -> str:
    return sql.Identifier(column).as_string(None)


def _literal_list(args: str) -> str:
    values = [v.strip() for v in args.split("|") if v.strip()]
    if not values:
        raise ConfigError("allowed() needs at least one value")
    return ", ".join(sql.Literal(v).as_string(None) for v in values)


def expand_rule(pipeline_id: str, entity: str, column: str, rule: str) -> RuleRow:
    """Expand one shorthand into a rule row whose expression is true for a passing row."""
    match = _CALL.match(rule)
    if match is None:
        raise ConfigError(f"rule {rule!r} on {entity}.{column} is not name or name(args)")
    name, args = match.group("name"), match.group("args")
    c = _col(column)
    kind: str
    if name == "not_null":
        kind, expression = "null", f"{c} IS NOT NULL"
    elif name == "non_negative":
        kind, expression = "range", f"{c} >= 0"
    elif name == "positive":
        kind, expression = "range", f"{c} > 0"
    elif name == "unique":
        kind, expression = "unique", c
    elif name == "allowed" and args:
        kind, expression = "allowed", f"{c} IN ({_literal_list(args)})"
    elif name == "regex" and args:
        kind, expression = "regex", f"{c} ~ {sql.Literal(args).as_string(None)}"
    else:
        raise ConfigError(f"unknown rule {rule!r} on {entity}.{column}")
    rule_id = f"{pipeline_id}.{entity}.{column}.{name}"
    return RuleRow(rule_id, entity, kind, expression, "error", "quarantine")
