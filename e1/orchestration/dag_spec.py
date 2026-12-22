"""Typed models for the DAG YAML files in ``airflow/config/dags/``.

Pure Python: importable without Airflow, so the main CI validates every DAG definition.
The Airflow side (``e1.orchestration.airflow_factory``) turns a ``DagSpec`` into a DAG.
"""

from __future__ import annotations

import re
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Literal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

from de_core.errors import ReturnCode

# Return codes every pipeline step returns (Overview tab), as plain ints for the DAG YAML.
RC_SUCCESS = int(ReturnCode.SUCCESS)
RC_SUCCESS_WITH_QUARANTINE = int(ReturnCode.SUCCESS_WITH_QUARANTINE)
RC_NO_NEW_DATA = int(ReturnCode.NO_NEW_DATA)
RC_QUALITY_THRESHOLD_BREACHED = int(ReturnCode.QUALITY_THRESHOLD_BREACHED)
RC_FAILURE = int(ReturnCode.FAILURE)
RETURN_CODES = frozenset(int(code) for code in ReturnCode)

_IDENT = r"^[a-z][a-z0-9_]*$"
_DURATION = re.compile(r"^\s*(\d+)\s*([smhd])\s*$")
_UNITS = {"s": "seconds", "m": "minutes", "h": "hours", "d": "days"}


class DagSpecError(ValueError):
    """A DAG YAML file is invalid; the message names the file and the field."""


def parse_duration(value: Any) -> timedelta:
    """Parse ``45s``, ``2m``, ``1h``, ``1d``, a number of seconds, or a timedelta."""
    if isinstance(value, timedelta):
        return value
    if isinstance(value, bool):
        raise ValueError("duration must be like '30s', '2m', '1h' or '1d'")
    if isinstance(value, int | float):
        return timedelta(seconds=float(value))
    if isinstance(value, str):
        match = _DURATION.match(value)
        if match:
            return timedelta(**{_UNITS[match.group(2)]: int(match.group(1))})
    raise ValueError("duration must be like '30s', '2m', '1h' or '1d'")


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class DefaultArgs(_Model):
    """Task defaults; every task inherits these unless it overrides them."""

    owner: str = "hifzan"
    retries: int = Field(default=3, ge=0, le=10)
    retry_delay: timedelta = timedelta(minutes=2)
    # Airflow 3 takes a multiplier: 0 disables backoff, 2.0 doubles the delay each retry.
    retry_exponential_backoff: float = Field(default=2.0, ge=0)
    max_retry_delay: timedelta | None = timedelta(minutes=30)
    execution_timeout: timedelta = timedelta(minutes=30)

    @field_validator("retry_delay", "max_retry_delay", "execution_timeout", mode="before")
    @classmethod
    def _duration(cls, value: Any) -> Any:
        return None if value is None else parse_duration(value)

    @field_validator("retry_exponential_backoff", mode="before")
    @classmethod
    def _backoff(cls, value: Any) -> Any:
        if isinstance(value, bool):
            return 2.0 if value else 0.0
        return value


class Expand(_Model):
    """Dynamic task mapping: one task instance per value, the value passed as ``param``."""

    param: str = Field(pattern=_IDENT)
    values: list[str] = Field(min_length=1)


class TaskSpec(_Model):
    """One task. ``callable`` is a dotted path to a function returning a return code 0-4."""

    task_id: str = Field(pattern=_IDENT)
    callable: str = Field(pattern=r"^[A-Za-z_][\w.]*[:.][A-Za-z_]\w*$")
    params: dict[str, Any] = Field(default_factory=dict)
    depends_on: list[str] = Field(default_factory=list)
    group: str | None = Field(default=None, pattern=_IDENT)
    pool: str | None = None
    priority_weight: int | None = Field(default=None, ge=1)
    execution_timeout: timedelta | None = None
    expand: Expand | None = None
    short_circuit_on_return_code: list[int] = Field(default_factory=list)
    inlets: list[str] = Field(default_factory=list)
    outlets: list[str] = Field(default_factory=list)

    @field_validator("execution_timeout", mode="before")
    @classmethod
    def _timeout(cls, value: Any) -> Any:
        return None if value is None else parse_duration(value)

    @field_validator("short_circuit_on_return_code")
    @classmethod
    def _codes(cls, value: list[int]) -> list[int]:
        bad = [code for code in value if code not in RETURN_CODES]
        if bad:
            raise ValueError(f"return codes must be 0-4, got {bad}")
        return value


class DeadlineSpec(_Model):
    """Alert when a run hasn't finished ``interval`` after its reference time (Airflow 3.1+)."""

    reference: Literal["dagrun_queued_at", "dagrun_logical_date"] = "dagrun_queued_at"
    interval: timedelta
    callback: str = "e1.orchestration.alerts.deadline_missed"

    @field_validator("interval", mode="before")
    @classmethod
    def _interval(cls, value: Any) -> Any:
        return parse_duration(value)


OnFailure = Literal["log", "alert", "ctl_run_failed"]


def _default_on_failure() -> list[OnFailure]:
    return ["log", "alert"]


class DagSpec(_Model):
    """One DAG definition file."""

    dag_id: str = Field(pattern=_IDENT)
    description: str = ""
    schedule: str | None = None
    schedule_assets: list[str] = Field(default_factory=list)
    timezone: str = "Asia/Dubai"
    start_date: date
    catchup: bool = False
    max_active_runs: int = Field(default=1, ge=1)
    default_args: DefaultArgs = DefaultArgs()
    pool: str | None = None
    priority_weight: int = Field(default=1, ge=1)
    tags: list[str] = Field(min_length=1)
    tasks: list[TaskSpec] = Field(min_length=1)
    publishes: list[str] = Field(default_factory=list)
    on_failure: list[OnFailure] = Field(default_factory=_default_on_failure)
    deadline: DeadlineSpec | None = None

    @field_validator("schedule")
    @classmethod
    def _cron(cls, value: str | None) -> str | None:
        if value is not None and len(value.split()) != 5:
            raise ValueError("schedule must be a 5-field cron expression")
        return value

    @field_validator("timezone")
    @classmethod
    def _tz(cls, value: str) -> str:
        try:
            ZoneInfo(value)
        except (ZoneInfoNotFoundError, ValueError) as exc:
            raise ValueError(f"unknown timezone {value!r}") from exc
        return value

    @model_validator(mode="after")
    def _graph(self) -> DagSpec:
        if self.schedule and self.schedule_assets:
            raise ValueError("set either schedule or schedule_assets, not both")
        ids = [t.task_id for t in self.tasks]
        dupes = sorted({i for i in ids if ids.count(i) > 1})
        if dupes:
            raise ValueError(f"duplicate task_id {dupes}")
        known = set(ids)
        for t in self.tasks:
            missing = [d for d in t.depends_on if d not in known]
            if missing:
                raise ValueError(f"task {t.task_id!r} depends_on unknown tasks {missing}")
        _check_acyclic({t.task_id: t.depends_on for t in self.tasks})
        return self

    def task(self, task_id: str) -> TaskSpec:
        return next(t for t in self.tasks if t.task_id == task_id)

    def leaves(self) -> list[str]:
        """Tasks nothing depends on; the asset-publishing step runs after them."""
        upstream = {d for t in self.tasks for d in t.depends_on}
        return [t.task_id for t in self.tasks if t.task_id not in upstream]


def _check_acyclic(edges: dict[str, list[str]]) -> None:
    state: dict[str, int] = {}

    def visit(node: str, path: list[str]) -> None:
        state[node] = 1
        for dep in edges[node]:
            if state.get(dep) == 1:
                raise ValueError(f"cycle: {' -> '.join([*path, node, dep])}")
            if dep not in state:
                visit(dep, [*path, node])
        state[node] = 2

    for node in edges:
        if node not in state:
            visit(node, [])


def _format_error(path: Path, exc: ValidationError) -> str:
    parts = []
    for err in exc.errors():
        loc = ".".join(str(p) for p in err["loc"]) or "<root>"
        parts.append(f"{loc}: {err['msg']}")
    return f"{path}: " + "; ".join(parts)


def load_dag_spec(path: Path) -> DagSpec:
    """Load and validate one YAML file; raise ``DagSpecError`` naming the file and field."""
    try:
        raw = yaml.safe_load(path.read_text())
    except yaml.YAMLError as exc:
        raise DagSpecError(f"{path}: not valid YAML: {exc}") from exc
    if not isinstance(raw, dict):
        raise DagSpecError(f"{path}: top level must be a mapping")
    try:
        spec = DagSpec.model_validate(raw)
    except ValidationError as exc:
        raise DagSpecError(_format_error(path, exc)) from exc
    if spec.dag_id != path.stem:
        raise DagSpecError(f"{path}: dag_id {spec.dag_id!r} must match the file name")
    return spec


def load_dag_specs(config_dir: Path) -> list[DagSpec]:
    """Load every ``*.yaml``/``*.yml`` file in ``config_dir``, sorted by file name."""
    files = sorted([*config_dir.glob("*.yaml"), *config_dir.glob("*.yml")])
    return [load_dag_spec(f) for f in files]
