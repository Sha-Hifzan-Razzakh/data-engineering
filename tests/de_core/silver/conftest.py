"""A fixture bank: migrated database, replayed fixture files, one extract run into bronze."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import pytest

from de_core.config import LoadedConfig, load_config
from de_core.load import run_extract
from de_core.state import migrate
from e1.replay import engine

REPO = Path(__file__).resolve().parents[3]
P1_PIPELINE = REPO / "specs" / "E1-uae-bank" / "P1-core-banking-batch" / "pipeline.yaml"
FIXTURES = REPO / "tests" / "e1" / "replay" / "fixtures"


@dataclass
class Bank:
    dsn: str
    loaded: LoadedConfig
    run_id: int


def p1(dsn: str) -> LoadedConfig:
    return load_config(P1_PIPELINE, env={"E1BANK_DSN": dsn})


@pytest.fixture
def bank(pg_dsn: str) -> Iterator[Bank]:
    migrate.upgrade(pg_dsn)
    engine.init(pg_dsn, FIXTURES)
    engine.advance(pg_dsn, 120)  # the whole fixture bank
    loaded = p1(pg_dsn)
    result = run_extract(loaded, target_dsn=pg_dsn)
    yield Bank(pg_dsn, loaded, result.run_id)
