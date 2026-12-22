"""Alembic environment: runs migrations online against E1BANK_DSN (or the URL set by caller).

``alembic.ini``'s logging config is applied unless the caller set the ``configure_logger``
attribute to False (``de_core.state.migrate`` does, except for ``engine db upgrade``), so the
``alembic`` command and ``engine db upgrade`` print each revision they apply.

The database must be UTF8. On a ``SQL_ASCII`` database psycopg returns text as bytes, which
breaks SQLAlchemy and every pipeline, so the upgrade stops with a message saying how to
recreate it.
"""

from __future__ import annotations

import os
from logging.config import fileConfig

from alembic import context
from sqlalchemy import Connection, create_engine, pool, text

from de_core.state.migrate import to_sqlalchemy_url

config = context.config

if config.config_file_name is not None and config.attributes.get("configure_logger", True):
    fileConfig(config.config_file_name, disable_existing_loggers=False)


class DatabaseEncodingError(RuntimeError):
    """The target database is not UTF8."""


def _url() -> str:
    url = config.get_main_option("sqlalchemy.url")
    if url:
        return url
    dsn = os.environ.get("E1BANK_DSN")
    if not dsn:
        raise RuntimeError("Set E1BANK_DSN or pass a DSN to de_core.state.migrate")
    return to_sqlalchemy_url(dsn)


def _check_encoding(connection: Connection) -> None:
    row = connection.execute(
        text(
            "SELECT current_database(), pg_encoding_to_char(encoding) FROM pg_database"
            " WHERE datname = current_database()"
        )
    ).one()
    database, encoding = row
    if encoding != "UTF8":
        raise DatabaseEncodingError(
            f"database {database!r} uses encoding {encoding}; the warehouse needs UTF8."
            f" Recreate it with `createdb -E UTF8 -T template0 --locale=C.UTF-8 {database}`"
            " (or a new cluster with `initdb -E UTF8 --locale=C.UTF-8`) and run the upgrade again"
        )


def run_migrations_offline() -> None:
    context.configure(url=_url(), literal_binds=True, version_table_schema="public")
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    # client_encoding=utf8 lets SQLAlchemy read the server version on a SQL_ASCII database, so
    # the encoding check below can explain the problem instead of failing on bytes.
    engine = create_engine(
        _url(), poolclass=pool.NullPool, connect_args={"client_encoding": "utf8"}
    )
    try:
        with engine.connect() as connection:
            _check_encoding(connection)
            connection.commit()  # end the check's transaction: alembic opens its own
            context.configure(connection=connection, version_table_schema="public")
            with context.begin_transaction():
                context.run_migrations()
    finally:
        engine.dispose()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
