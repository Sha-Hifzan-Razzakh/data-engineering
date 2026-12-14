"""Alembic environment: runs migrations online against E1BANK_DSN (or the URL set by caller)."""

from __future__ import annotations

import os

from alembic import context
from sqlalchemy import create_engine, pool

from de_core.state.migrate import to_sqlalchemy_url

config = context.config


def _url() -> str:
    url = config.get_main_option("sqlalchemy.url")
    if url:
        return url
    dsn = os.environ.get("E1BANK_DSN")
    if not dsn:
        raise RuntimeError("Set E1BANK_DSN or pass a DSN to de_core.state.migrate")
    return to_sqlalchemy_url(dsn)


def run_migrations_offline() -> None:
    context.configure(url=_url(), literal_binds=True, version_table_schema="public")
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    engine = create_engine(_url(), poolclass=pool.NullPool)
    with engine.connect() as connection:
        context.configure(connection=connection, version_table_schema="public")
        with context.begin_transaction():
            context.run_migrations()
    engine.dispose()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
