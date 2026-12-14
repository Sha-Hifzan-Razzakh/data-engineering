"""Shared plumbing for P2 task callables: config paths, DSN, Airflow interval parsing."""

from __future__ import annotations

import os
from datetime import UTC, date, datetime
from pathlib import Path

from de_core.config.loader import LoadedConfig, load_config
from de_core.errors import ConfigError

REPO = Path(__file__).resolve().parents[2]
SPECS = REPO / "specs" / "E1-uae-bank" / "P2-orchestration"


def pipeline_path(source: str) -> Path:
    """``specs/E1-uae-bank/P2-orchestration/<source>/pipeline.yaml``."""
    return SPECS / source / "pipeline.yaml"


def load_pipeline(source: str) -> LoadedConfig:
    return load_config(pipeline_path(source))


def target_dsn(dsn: str | None = None) -> str:
    """The warehouse DSN: an explicit value, else ``E1BANK_DSN``."""
    target = dsn or os.environ.get("E1BANK_DSN")
    if not target:
        raise ConfigError("set E1BANK_DSN (or pass dsn) to run P2 pipelines")
    return target


def parse_when(value: str | date | datetime | None) -> datetime | None:
    """An Airflow-rendered timestamp (``{{ data_interval_end }}``) or a date, as UTC."""
    if value is None or value == "" or value == "None":
        return None
    if isinstance(value, datetime):
        moment = value
    elif isinstance(value, date):
        moment = datetime(value.year, value.month, value.day)
    else:
        moment = datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
    return moment if moment.tzinfo else moment.replace(tzinfo=UTC)


def interval(
    start: str | date | datetime | None, end: str | date | datetime | None
) -> tuple[datetime, datetime] | None:
    """``(start, end)`` from rendered values; ``None`` when no end is given."""
    until = parse_when(end)
    if until is None:
        return None
    return (parse_when(start) or until, until)
