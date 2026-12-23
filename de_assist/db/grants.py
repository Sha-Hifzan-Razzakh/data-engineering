"""The rights of the Assist writer role (``ASSIST_DSN``), in one place (known issue A6).

Assist writes two schemas and nothing else: ``assist`` (conversations, analyses, sources, recipe
runs) and ``analytics`` (one mart per recipe). :func:`writer_grants` is the SQL that gives a role
exactly that; ``de-assist db grant-writer`` prints or applies it, the Airflow compose applies it
after the migrations, and the operations manual (section 19.1) shows the same text, which a test
compares with :func:`render`, so the three cannot drift.

The statements are idempotent (``GRANT`` twice is a no-op), so applying them after every
migration is safe and picks up tables a new migration added. ``ALTER DEFAULT PRIVILEGES`` covers
tables the owner creates later, but only those created by that role: it must name the role that
runs the migrations.

Identifiers are checked against a plain lower-case pattern instead of quoted, so the SQL reads
the same in the manual as it runs here.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

import psycopg
from psycopg import sql

SCHEMAS = ("assist", "analytics")
#: Rights on the tables: UPDATE for the run records (running -> succeeded / failed, the analysis
#: link, the reuse stamp), DELETE for pruning old recipe runs (``de-assist recipes prune``).
TABLE_RIGHTS = "SELECT, INSERT, UPDATE, DELETE"
#: Rights on sequences (today every key is an identity column, whose sequence needs none; a
#: later table with a serial key would).
SEQUENCE_RIGHTS = "USAGE, SELECT, UPDATE"
DEFAULT_ROLE = "assist_writer"
PASSWORD_ENV = "ASSIST_WRITER_PASSWORD"

_IDENT = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")


class GrantError(ValueError):
    """A role, database or owner name that is not a plain identifier, or a missing password."""


def ident(name: str, what: str = "name") -> str:
    """``name`` when it is a plain lower-case identifier (no quoting needed), else GrantError."""
    if not _IDENT.match(name):
        raise GrantError(
            f"{what} {name!r}: use a lower-case identifier (letters, digits, _; not starting with"
            " a digit)"
        )
    return name


def writer_grants(role: str, *, database: str, owner: str) -> list[str]:
    """The statements that let ``role`` write ``assist.*`` and ``analytics.*`` and nothing else.

    ``owner`` is the role that creates the tables (runs ``engine db upgrade``): default
    privileges apply to the tables it creates later. Run them as that owner or a superuser.
    """
    r = ident(role, "role")
    db = ident(database, "database")
    o = ident(owner, "owner")
    schemas = ", ".join(SCHEMAS)
    return [
        f"GRANT CONNECT ON DATABASE {db} TO {r};",
        f"GRANT USAGE, CREATE ON SCHEMA {schemas} TO {r};",
        f"GRANT {TABLE_RIGHTS} ON ALL TABLES IN SCHEMA {schemas} TO {r};",
        f"GRANT {SEQUENCE_RIGHTS} ON ALL SEQUENCES IN SCHEMA {schemas} TO {r};",
        f"ALTER DEFAULT PRIVILEGES FOR ROLE {o} IN SCHEMA {schemas}\n"
        f"  GRANT {TABLE_RIGHTS} ON TABLES TO {r};",
        f"ALTER DEFAULT PRIVILEGES FOR ROLE {o} IN SCHEMA {schemas}\n"
        f"  GRANT {SEQUENCE_RIGHTS} ON SEQUENCES TO {r};",
    ]


def render(role: str, *, database: str, owner: str) -> str:
    """The grant statements as one SQL text (what the CLI prints and the manual shows)."""
    return "\n".join(writer_grants(role, database=database, owner=owner)) + "\n"


@dataclass(frozen=True)
class GrantResult:
    role: str
    database: str
    owner: str
    created: bool
    """True when the role did not exist and was created (LOGIN, password from the env var)."""
    password_set: bool
    statements: tuple[str, ...]


def role_exists(conn: psycopg.Connection[Any], role: str) -> bool:
    row = conn.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,)).fetchone()
    return row is not None


def apply_writer_grants(
    conn: psycopg.Connection[Any],
    role: str,
    *,
    password: str | None = None,
    owner: str | None = None,
) -> GrantResult:
    """Create ``role`` (LOGIN) when missing, set its password when one is given, and grant.

    ``owner`` defaults to the connected user (who should be the role that runs migrations).
    The password is sent as a literal of the ``CREATE`` / ``ALTER ROLE`` statement (utility
    statements take no bind parameters) and never logged or returned. One transaction.
    """
    r = ident(role, "role")
    row = conn.execute("SELECT current_database(), current_user").fetchone()
    assert row is not None
    database, current = str(row[0]), str(row[1])
    o = ident(owner or current, "owner")
    statements = writer_grants(r, database=ident(database, "database"), owner=o)
    created = False
    with conn.transaction():
        if not role_exists(conn, r):
            if password is None:
                raise GrantError(
                    f"role {r} does not exist: pass --password-env so it can be created with a"
                    " password, or create it first"
                )
            conn.execute(
                sql.SQL("CREATE ROLE {} LOGIN PASSWORD {}").format(
                    sql.Identifier(r), sql.Literal(password)
                )
            )
            created = True
        elif password is not None:
            conn.execute(
                sql.SQL("ALTER ROLE {} LOGIN PASSWORD {}").format(
                    sql.Identifier(r), sql.Literal(password)
                )
            )
        for stmt in statements:
            conn.execute(stmt.encode())
    return GrantResult(
        role=r,
        database=database,
        owner=o,
        created=created,
        password_set=password is not None,
        statements=tuple(statements),
    )


def manual_block(statements: Sequence[str]) -> str:
    """The statements as the ``sql`` block of the operations manual (19.1)."""
    return "```sql\n" + "\n".join(statements) + "\n```"
