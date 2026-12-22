"""Run the Alembic migrations in ``migrations/`` against a Postgres DSN."""

from __future__ import annotations

from pathlib import Path

from alembic import command
from alembic.config import Config

REPO_ROOT = Path(__file__).resolve().parents[2]
ALEMBIC_INI = REPO_ROOT / "alembic.ini"


def to_sqlalchemy_url(dsn: str) -> str:
    """Turn a libpq-style ``postgresql://`` DSN into a SQLAlchemy psycopg 3 URL."""
    for prefix in ("postgresql+psycopg://", "postgresql://", "postgres://"):
        if dsn.startswith(prefix):
            return "postgresql+psycopg://" + dsn[len(prefix) :]
    raise ValueError("expected a postgresql:// DSN")


def alembic_config(dsn: str, *, log: bool = False) -> Config:
    """Alembic config bound to ``dsn``, independent of the current working directory.

    ``log=True`` lets ``migrations/env.py`` apply ``alembic.ini``'s logging config, so each
    applied revision is printed (``engine db upgrade``). Library callers (tests, task callables)
    keep their own logging setup.
    """
    cfg = Config(str(ALEMBIC_INI))
    cfg.attributes["configure_logger"] = log
    cfg.set_main_option("script_location", str(REPO_ROOT / "migrations"))
    # ConfigParser interpolation treats % specially.
    cfg.set_main_option("sqlalchemy.url", to_sqlalchemy_url(dsn).replace("%", "%%"))
    return cfg


def upgrade(dsn: str, revision: str = "head", *, log: bool = False) -> None:
    """Apply migrations up to ``revision``."""
    command.upgrade(alembic_config(dsn, log=log), revision)


def downgrade(dsn: str, revision: str = "base", *, log: bool = False) -> None:
    """Roll migrations back to ``revision`` (``base`` removes everything)."""
    command.downgrade(alembic_config(dsn, log=log), revision)
