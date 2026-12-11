"""Typed quality rules and the ``quality.yaml`` profile that holds them.

A rule says which rows of an entity's batch pass, and what happens to the rows that don't:

- ``quarantine``: move them to ``quarantine.<entity>`` with the rule id and a reason code.
- ``warn``: keep them, count them in ``ctl.step_log``.
- ``fail``: keep them, but the run returns code 3 and gold is not written.
- ``fix``: correct them in place (``set``) and optionally raise a flag column.

Rules on the ``source`` layer run against the batch as it came from bronze (source column
names, before transforms); ``target`` rules (the inline ``rules:`` on a pipeline column) run
after the silver transforms in PR-08. SQL fragments in ``check``, ``derive`` and ``set`` are
trusted repo configuration, like ``source_filter`` in ``pipeline.yaml``; ``$stage`` in them is
replaced by the quoted stage table, so a check can compare a row with other rows of the batch.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

from de_core.errors import ConfigError

RuleKind = Literal[
    "null",
    "unique",
    "range",
    "allowed",
    "regex",
    "reference",
    "cross_column",
    "cross_table",
    "statistical",
]
Action = Literal["quarantine", "warn", "fail", "fix"]
Severity = Literal["warn", "error"]
Layer = Literal["source", "target"]
Metric = Literal["quarantine_share", "null_rate", "row_count", "mean"]

_IDENT = re.compile(r"^[a-z_][a-z0-9_]*$")
_QUALIFIED_COLUMN = re.compile(r"^[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*$")
_RULE_ID = re.compile(r"^[A-Za-z][A-Za-z0-9_]*$")
_ORDER = re.compile(r"^(?P<col>[a-z_][a-z0-9_]*)(?:\s+(?P<dir>asc|desc))?$", re.IGNORECASE)


def _ident(value: str, what: str) -> str:
    if not _IDENT.match(value):
        raise ValueError(f"{what} {value!r} must be lower_snake_case")
    return value


class QualityRule(BaseModel):
    """One quality rule. Which fields are needed depends on ``kind`` (checked on load)."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    id: str
    entity: str | list[str]
    kind: RuleKind
    description: str = ""
    severity: Severity = "error"
    action: Action = "quarantine"
    reason: str | None = None
    layer: Layer = "source"

    # null, range, allowed, regex, reference, statistical(null_rate, mean)
    column: str | None = None
    allow_null: bool = False
    # null
    blank_is_null: bool = False
    # range
    min: float | int | str | None = None
    max: float | int | str | None = None
    # allowed
    values: list[str | int | float] = Field(default_factory=list)
    # regex
    pattern: str | None = None
    # unique
    columns: list[str] = Field(default_factory=list)
    keep_order: list[str] = Field(default_factory=list)
    # reference: schema.table.column, plus the same-run stage of another entity
    references: str | None = None
    also_stage_of: str | None = None
    # cross_column, cross_table (and an explicit pass condition for any kind)
    check: str | None = None
    derive: dict[str, str] = Field(default_factory=dict)
    stage_index: list[str] = Field(default_factory=list)  # index the stage before checking
    # statistical
    metric: Metric | None = None
    # fix
    set: dict[str, str] = Field(default_factory=dict)
    flag_column: str | None = None

    @field_validator("id")
    @classmethod
    def _id(cls, value: str) -> str:
        if not _RULE_ID.match(value):
            raise ValueError(f"rule id {value!r} must be letters, digits and underscores")
        return value

    @field_validator("entity")
    @classmethod
    def _entity(cls, value: str | list[str]) -> str | list[str]:
        for name in [value] if isinstance(value, str) else value:
            if name != "*":
                _ident(name, "entity")
        return value

    @field_validator("column", "flag_column", "also_stage_of")
    @classmethod
    def _column(cls, value: str | None) -> str | None:
        return None if value is None else _ident(value, "column")

    @field_validator("columns", "stage_index")
    @classmethod
    def _columns(cls, value: list[str]) -> list[str]:
        return [_ident(v, "column") for v in value]

    @field_validator("keep_order")
    @classmethod
    def _keep_order(cls, value: list[str]) -> list[str]:
        for item in value:
            if not _ORDER.match(item.strip()):
                raise ValueError(f"keep_order item {item!r} must be 'column [asc|desc]'")
        return value

    @field_validator("references")
    @classmethod
    def _references(cls, value: str | None) -> str | None:
        if value is not None and not _QUALIFIED_COLUMN.match(value):
            raise ValueError(f"references {value!r} must be schema.table.column")
        return value

    @field_validator("derive", "set")
    @classmethod
    def _names(cls, value: dict[str, str]) -> dict[str, str]:
        for name in value:
            _ident(name, "column")
        return value

    @field_validator("reason")
    @classmethod
    def _reason(cls, value: str | None) -> str | None:
        if value is not None and not re.match(r"^[A-Z][A-Z0-9_]*$", value):
            raise ValueError(f"reason {value!r} must be UPPER_SNAKE_CASE")
        return value

    @model_validator(mode="after")
    def _kind_fields(self) -> QualityRule:
        kind, need = self.kind, []
        if kind in ("null", "range", "allowed", "regex", "reference") and self.check is None:
            need += [] if self.column else ["column"]
        if kind == "range" and self.check is None and self.min is None and self.max is None:
            need.append("min or max")
        if kind == "allowed" and self.check is None and not self.values:
            need.append("values")
        if kind == "regex" and self.check is None and not self.pattern:
            need.append("pattern")
        if kind == "reference" and self.check is None and not self.references:
            need.append("references")
        if kind == "unique" and not self.columns:
            need.append("columns")
        if kind in ("cross_column", "cross_table") and not self.check:
            need.append("check")
        if kind == "statistical":
            if self.metric is None:
                need.append("metric")
            if self.min is None and self.max is None:
                need.append("min or max")
            if self.metric in ("null_rate", "mean") and not self.column:
                need.append("column")
        if need:
            raise ValueError(f"{kind} rule {self.id} needs {', '.join(need)}")
        if self.action == "fix" and kind != "unique" and not self.set:
            raise ValueError(f"fix rule {self.id} needs set")
        if self.action == "quarantine" and kind == "statistical":
            raise ValueError(f"statistical rule {self.id} can warn or fail, not quarantine")
        return self

    @property
    def reason_code(self) -> str:
        """Reason stored with quarantined rows: explicit, else the rule id."""
        return self.reason or self.id.upper()

    def entities(self, known: list[str]) -> list[str]:
        """The entities this rule applies to, with ``*`` expanded."""
        names = [self.entity] if isinstance(self.entity, str) else list(self.entity)
        if "*" in names:
            return list(known)
        unknown = [n for n in names if n not in known]
        if unknown:
            raise ConfigError(f"rule {self.id} names unknown entities: {', '.join(unknown)}")
        return names

    def for_entity(self, entity: str) -> QualityRule:
        """A copy bound to one entity (``*`` and lists expanded)."""
        return self.model_copy(update={"entity": entity})


class QualityProfile(BaseModel):
    """The ``quality.yaml`` document."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    version: Literal[1]
    pipeline: str
    rules: list[QualityRule] = Field(min_length=1)

    @model_validator(mode="after")
    def _unique_ids(self) -> QualityProfile:
        ids = [r.id for r in self.rules]
        dupes = sorted({i for i in ids if ids.count(i) > 1})
        if dupes:
            raise ValueError(f"duplicate rule ids: {', '.join(dupes)}")
        return self


def _format(exc: ValidationError) -> str:
    parts = []
    for err in exc.errors():
        where = ".".join(str(p) for p in err["loc"]) or "<root>"
        parts.append(f"{where}: {err['msg']}")
    return "; ".join(parts)


def parse_profile(text: str) -> QualityProfile:
    """Validate a ``quality.yaml`` document; errors name the field."""
    try:
        raw: Any = yaml.safe_load(text)
    except yaml.YAMLError as exc:
        raise ConfigError(f"quality profile is not valid YAML: {exc}") from exc
    try:
        return QualityProfile.model_validate(raw)
    except ValidationError as exc:
        raise ConfigError(f"invalid quality profile: {_format(exc)}") from exc


def load_profile(path: str | Path) -> QualityProfile:
    """Read and validate a ``quality.yaml`` file."""
    file = Path(path)
    try:
        return parse_profile(file.read_text(encoding="utf-8"))
    except OSError as exc:
        raise ConfigError(f"cannot read quality profile {file}: {exc}") from exc


def order_terms(keep_order: list[str]) -> list[tuple[str, bool]]:
    """``['col desc']`` -> ``[('col', True)]`` where True means descending."""
    terms = []
    for item in keep_order:
        m = _ORDER.match(item.strip())
        assert m is not None  # validated on load
        terms.append((m.group("col"), (m.group("dir") or "asc").lower() == "desc"))
    return terms
