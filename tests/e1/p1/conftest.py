"""Fixtures for P1 FX and gold dimensions, on top of the silver fixture bank."""

from __future__ import annotations

from pathlib import Path

import pytest

from de_core.silver import run_silver
from tests.de_core.silver.conftest import P1_PIPELINE, Bank, bank, p1

__all__ = ["ECB_FIXTURE", "P1_PIPELINE", "Bank", "bank", "p1", "silver_bank"]

ECB_FIXTURE = Path(__file__).parent / "fixtures" / "ecb_exr_2026q4.csv"


@pytest.fixture
def silver_bank(bank: Bank) -> Bank:
    """The fixture bank loaded through silver."""
    run_silver(bank.loaded, dsn=bank.dsn, run_id=bank.run_id)
    return bank
