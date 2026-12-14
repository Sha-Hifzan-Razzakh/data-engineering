"""Paths and config loading shared by P5 task callables."""

from __future__ import annotations

from pathlib import Path

from de_core.config.loader import LoadedConfig, load_config

REPO = Path(__file__).resolve().parents[2]
SPECS = REPO / "specs" / "E1-uae-bank" / "P5-counterparty-master"
SQL = REPO / "sql" / "e1" / "p5"


def pipeline_path(source: str) -> Path:
    """``specs/E1-uae-bank/P5-counterparty-master/<source>/pipeline.yaml``."""
    return SPECS / source / "pipeline.yaml"


def load_pipeline(source: str) -> LoadedConfig:
    return load_config(pipeline_path(source))


def sql_path(name: str) -> Path:
    """A file under ``sql/e1/p5/``."""
    return SQL / name
