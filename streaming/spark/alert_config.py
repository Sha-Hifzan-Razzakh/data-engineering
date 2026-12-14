"""Settings and alert rules for ``balance_and_alerts`` (P4 tab, ADR-029, ADR-030).

Pure Python (no Spark import), so the rule config and the alert key are unit-tested in
the main CI. Rules come from ``streaming/alerts.yaml``; thresholds are never in code.
"""

from __future__ import annotations

import hashlib
import os
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import yaml

JOB_NAME = "balance_and_alerts"
EVENTS_TOPIC = "e1bank.events.account"
DLQ_TOPIC = "e1bank.dlq"
CHECKPOINT_VERSION = "v1"
DEFAULT_RULES_PATH = Path(__file__).resolve().parents[1] / "alerts.yaml"

EVENT_TYPES = ("AccountOpened", "TransactionPosted", "LoanStatusChanged")
DEBIT_TYPES = ("VYDAJ", "VYBER")  # Berka type codes for money leaving the account
STATELESS_RULES = ("LARGE_DEBIT", "LOW_BALANCE", "NEGATIVE_BALANCE", "LOAN_IN_DEBT")
STATEFUL_RULES = ("DEBIT_BURST",)  # need counts across batches, evaluated in Postgres
KNOWN_RULES = STATELESS_RULES + STATEFUL_RULES


class AlertConfigError(ValueError):
    """``alerts.yaml`` is missing a field, names an unknown rule or has a bad value."""


@dataclass(frozen=True)
class AlertRule:
    """One rule from ``alerts.yaml``."""

    id: str
    severity: str
    event: str
    enabled: bool = True
    description: str = ""
    params: dict[str, Any] = field(default_factory=dict)

    def threshold_aed(self) -> Decimal | None:
        value = self.params.get("threshold_aed")
        return None if value is None else Decimal(str(value))

    def routing_key(self, template: str) -> str:
        return template.format(rule=self.id.lower(), severity=self.severity)


@dataclass(frozen=True)
class AlertConfig:
    """The whole ``alerts.yaml``."""

    rules: tuple[AlertRule, ...]
    window_minutes: int = 60
    czk_to_aed_fallback: Decimal = Decimal("0.1587")
    unresolved_warn_hours: int = 24
    exchange: str = "alerts"
    routing_key_template: str = "alert.{rule}.{severity}"

    def enabled(self, rule_id: str) -> AlertRule | None:
        rule = next((r for r in self.rules if r.id == rule_id), None)
        return rule if rule is not None and rule.enabled else None

    @property
    def by_id(self) -> dict[str, AlertRule]:
        return {r.id: r for r in self.rules}


def _require(raw: dict[str, Any], key: str, where: str) -> Any:
    if key not in raw:
        raise AlertConfigError(f"{where}: missing '{key}'")
    return raw[key]


def parse_config(raw: dict[str, Any]) -> AlertConfig:
    """Validate a loaded ``alerts.yaml`` mapping."""
    rules: list[AlertRule] = []
    seen: set[str] = set()
    for i, item in enumerate(_require(raw, "rules", "alerts.yaml") or []):
        where = f"rules.{i}"
        rule_id = str(_require(item, "id", where))
        if rule_id not in KNOWN_RULES:
            raise AlertConfigError(f"{where}.id: unknown rule {rule_id!r}")
        if rule_id in seen:
            raise AlertConfigError(f"{where}.id: duplicate rule {rule_id!r}")
        seen.add(rule_id)
        event = str(_require(item, "event", where))
        if event not in EVENT_TYPES:
            raise AlertConfigError(f"{where}.event: unknown event type {event!r}")
        severity = str(_require(item, "severity", where))
        if severity not in ("low", "medium", "high"):
            raise AlertConfigError(f"{where}.severity: must be low, medium or high")
        params = dict(item.get("params") or {})
        if rule_id in ("LARGE_DEBIT", "LOW_BALANCE", "NEGATIVE_BALANCE"):
            if "threshold_aed" not in params:
                raise AlertConfigError(f"{where}.params.threshold_aed: required for {rule_id}")
            try:
                Decimal(str(params["threshold_aed"]))
            except ArithmeticError as exc:
                raise AlertConfigError(f"{where}.params.threshold_aed: not a number") from exc
        if rule_id == "DEBIT_BURST" and int(params.get("min_debits", 0)) < 2:
            raise AlertConfigError(f"{where}.params.min_debits: must be 2 or more")
        rules.append(
            AlertRule(
                id=rule_id,
                severity=severity,
                event=event,
                enabled=bool(item.get("enabled", True)),
                description=str(item.get("description", "")),
                params=params,
            )
        )
    window = int(raw.get("window_minutes", 60))
    if window < 1 or 1440 % window:
        raise AlertConfigError("window_minutes: must divide a day evenly (e.g. 15, 30, 60)")
    delivery = raw.get("delivery") or {}
    return AlertConfig(
        rules=tuple(rules),
        window_minutes=window,
        czk_to_aed_fallback=Decimal(
            str((raw.get("fx") or {}).get("czk_to_aed_fallback", "0.1587"))
        ),
        unresolved_warn_hours=int(
            (raw.get("inferred_accounts") or {}).get("unresolved_warn_hours", 24)
        ),
        exchange=str(delivery.get("exchange", "alerts")),
        routing_key_template=str(delivery.get("routing_key", "alert.{rule}.{severity}")),
    )


def load_config(path: str | Path | None = None) -> AlertConfig:
    """Load ``alerts.yaml`` (or ``E1_ALERTS_CONFIG``) and validate it."""
    chosen = Path(path or os.environ.get("E1_ALERTS_CONFIG") or DEFAULT_RULES_PATH)
    with chosen.open(encoding="utf-8") as fh:
        raw = yaml.safe_load(fh) or {}
    if not isinstance(raw, dict):
        raise AlertConfigError(f"{chosen}: expected a mapping")
    return parse_config(raw)


def window_start(event_ts: datetime, window_minutes: int) -> datetime:
    """Start of the fixed window (aligned to UTC midnight) that ``event_ts`` falls in."""
    ts = event_ts.astimezone(UTC) if event_ts.tzinfo else event_ts.replace(tzinfo=UTC)
    midnight = ts.replace(hour=0, minute=0, second=0, microsecond=0)
    minutes = int((ts - midnight).total_seconds() // 60)
    return midnight + timedelta(minutes=minutes - minutes % window_minutes)


def alert_id(rule: str, account_id: int, start: datetime) -> str:
    """SHA-256 of rule, account and window start: one alert per rule, account and window."""
    stamp = start.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    return hashlib.sha256(f"{rule}|{int(account_id)}|{stamp}".encode()).hexdigest()


@dataclass(frozen=True)
class JobSettings:
    """Runtime settings for the job, read from the environment by :meth:`from_env`."""

    bootstrap: str = "localhost:9092"
    dsn: str = "postgresql://e1bank:e1bank@localhost:5432/e1bank"
    rabbitmq_url: str = "amqp://e1bank:e1bank@localhost:5672/%2F"
    checkpoint_root: str = "checkpoints"
    checkpoint_version: str = CHECKPOINT_VERSION
    events_topic: str = EVENTS_TOPIC
    dlq_topic: str = DLQ_TOPIC
    max_offsets_per_trigger: int = 20_000
    starting_offsets: str = "earliest"
    fail_on_data_loss: bool = True
    latency_retention_days: int = 7
    publish: bool = True  # set E1_ALERTS_PUBLISH=0 to keep alerts pending (no RabbitMQ)

    @property
    def checkpoint_dir(self) -> str:
        return f"{self.checkpoint_root.rstrip('/')}/{JOB_NAME}/{self.checkpoint_version}"

    @classmethod
    def from_env(cls) -> JobSettings:
        return cls(
            bootstrap=os.environ.get("KAFKA_BOOTSTRAP", cls.bootstrap),
            dsn=os.environ.get("E1BANK_DSN", cls.dsn),
            rabbitmq_url=os.environ.get("RABBITMQ_AMQP_URL", cls.rabbitmq_url),
            checkpoint_root=os.environ.get("E1_CHECKPOINT_ROOT", cls.checkpoint_root),
            checkpoint_version=os.environ.get(
                "E1_ALERTS_CHECKPOINT_VERSION", cls.checkpoint_version
            ),
            max_offsets_per_trigger=int(
                os.environ.get("E1_MAX_OFFSETS_PER_TRIGGER", cls.max_offsets_per_trigger)
            ),
            publish=os.environ.get("E1_ALERTS_PUBLISH", "1") not in ("0", "false", "no"),
        )


__all__ = [
    "DEBIT_TYPES",
    "EVENT_TYPES",
    "JOB_NAME",
    "AlertConfig",
    "AlertConfigError",
    "AlertRule",
    "JobSettings",
    "alert_id",
    "load_config",
    "parse_config",
    "window_start",
]
