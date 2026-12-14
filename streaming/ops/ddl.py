"""Idempotent DDL for the stream sink and control tables (no Alembic revision)."""

from __future__ import annotations

from collections.abc import Iterable
from pathlib import Path
from typing import Any

import psycopg

SQL_DIR = Path(__file__).resolve().parents[1] / "sql"
CTL_STREAM = SQL_DIR / "ctl_stream.sql"
GOLD_STREAM = SQL_DIR / "gold_stream.sql"  # gold.stream_latency is shared with balance_and_alerts
PRICE_STREAM = SQL_DIR / "price_stream.sql"
DDL_FILES = (CTL_STREAM, GOLD_STREAM, PRICE_STREAM)


def ensure_tables(conn: psycopg.Connection[Any], files: Iterable[Path] = DDL_FILES) -> None:
    """Create the ctl.* and price stream tables if they don't exist; safe to call every run."""
    for path in files:
        conn.execute(path.read_text(encoding="utf-8"))


__all__ = ["CTL_STREAM", "DDL_FILES", "GOLD_STREAM", "PRICE_STREAM", "SQL_DIR", "ensure_tables"]
