"""Shared access to the P1 pipeline.yaml for tests."""

from __future__ import annotations

from pathlib import Path

from de_core.config import LoadedConfig, load_config

REPO = Path(__file__).resolve().parents[2]
P1_PIPELINE = REPO / "specs" / "E1-uae-bank" / "P1-core-banking-batch" / "pipeline.yaml"
P1_ENTITIES = [
    "transaction",
    "account",
    "client",
    "disposition",
    "loan",
    "card",
    "standing_order",
    "district",
]


def load_p1(dsn: str = "postgresql://user@localhost/e1bank") -> LoadedConfig:
    return load_config(P1_PIPELINE, env={"E1BANK_DSN": dsn})
