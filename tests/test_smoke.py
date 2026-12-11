import psycopg
import pytest
from typer.testing import CliRunner

import de_core
from de_core.cli import app


def test_package_imports() -> None:
    assert de_core.__doc__
    assert de_core.__version__


def test_cli_version() -> None:
    result = CliRunner().invoke(app, ["version"])
    assert result.exit_code == 0
    assert de_core.__version__ in result.stdout


@pytest.mark.db
def test_fresh_database(pg_dsn: str) -> None:
    with psycopg.connect(pg_dsn) as conn:
        assert conn.execute("SELECT 1").fetchone() == (1,)
        assert conn.execute("SHOW wal_level").fetchone() is not None
