from pathlib import Path

import pytest

from de_core.state import migrate

FIXTURES = Path(__file__).parent / "fixtures"


@pytest.fixture
def fixtures_dir() -> Path:
    return FIXTURES


@pytest.fixture
def bank_dsn(pg_dsn: str) -> str:
    """A fresh database with every migration applied."""
    migrate.upgrade(pg_dsn)
    return pg_dsn
