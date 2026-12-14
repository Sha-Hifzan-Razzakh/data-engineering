"""Immutable bronze: source columns as received plus audit columns, append-only.

Bronze copies the projected source columns with their source types and adds ``_run_id``,
``_ingested_at``, ``_source_ref``, ``_row_hash`` and ``_src_updated_at``. Rows are only ever
appended: a trigger rejects UPDATE, DELETE and TRUNCATE for everyone (owner included), and
UPDATE/DELETE/TRUNCATE privileges are revoked from PUBLIC and from the app role, which keeps
only SELECT and INSERT. Batches arrive through ``COPY`` into a temporary table and one
``INSERT ... SELECT`` that computes the row hash with the same SQL expression silver uses.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import psycopg
from psycopg import sql

from de_core.errors import ConfigError
from de_core.metadata import ColumnInfo, read_columns
from de_core.sqlgen import build_row_hash, qualified

log = logging.getLogger(__name__)

#: Audit columns on every bronze table, in order.
BRONZE_AUDIT: tuple[tuple[str, str], ...] = (
    ("_run_id", "bigint NOT NULL"),
    ("_ingested_at", "timestamptz NOT NULL DEFAULT now()"),
    ("_source_ref", "text NOT NULL"),
    ("_row_hash", "char(64) NOT NULL"),
    ("_src_updated_at", "timestamptz"),
)
AUDIT_NAMES = frozenset(name for name, _ in BRONZE_AUDIT)

_IDENT = re.compile(r"^[a-z_][a-z0-9_]*$")
_GUARD_FN = sql.Identifier("bronze", "forbid_change")


def _split(table: str) -> tuple[str, str]:
    schema, _, name = table.partition(".")
    if not name or not _IDENT.match(schema) or not _IDENT.match(name):
        raise ConfigError(f"bronze table {table!r} must be schema.table in lower_snake_case")
    return schema, name


def build_bronze_ddl(table: str, columns: Sequence[ColumnInfo]) -> sql.Composed:
    """``CREATE TABLE IF NOT EXISTS`` with source types (all nullable, as received) + audit."""
    if not columns:
        raise ConfigError(f"bronze table {table!r} needs at least one source column")
    clash = [c.name for c in columns if c.name in AUDIT_NAMES]
    if clash:
        raise ConfigError(f"source columns clash with bronze audit columns: {', '.join(clash)}")
    parts: list[sql.Composable] = [
        sql.SQL("{} {}").format(sql.Identifier(c.name), sql.SQL(c.data_type)) for c in columns
    ]
    parts += [sql.SQL("{} {}").format(sql.Identifier(n), sql.SQL(t)) for n, t in BRONZE_AUDIT]
    return sql.SQL("CREATE TABLE IF NOT EXISTS {} (\n    {}\n)").format(
        qualified(table), sql.SQL(",\n    ").join(parts)
    )


_GUARD_SQL = """
CREATE OR REPLACE FUNCTION bronze.forbid_change() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'bronze table %.% is append-only (% refused)',
        TG_TABLE_SCHEMA, TG_TABLE_NAME, TG_OP
        USING ERRCODE = 'insufficient_privilege';
END;
$$
"""


@dataclass(frozen=True)
class BronzeTable:
    """A bronze table and the source columns it carries (in COPY order)."""

    table: str
    columns: tuple[str, ...]
    added_columns: tuple[str, ...] = ()


def ensure_bronze(
    conn: psycopg.Connection[Any],
    table: str,
    columns: Sequence[ColumnInfo],
    *,
    app_role: str | None = None,
) -> BronzeTable:
    """Create (or extend) a bronze table, make it append-only and set its grants.

    A source column the table doesn't have yet is added (``ADD COLUMN``, nullable): schema
    evolution in bronze is additive only. Safe to call on every run.
    """
    schema, name = _split(table)
    conn.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(schema)))
    conn.execute(build_bronze_ddl(table, columns))
    existing = {c.name for c in read_columns(conn, schema, name)}
    added = [c for c in columns if c.name not in existing]
    for col in added:
        conn.execute(
            sql.SQL("ALTER TABLE {} ADD COLUMN IF NOT EXISTS {} {}").format(
                qualified(table), sql.Identifier(col.name), sql.SQL(col.data_type)
            )
        )
        log.warning("bronze column added", extra={"table": table, "column": col.name})
    conn.execute(
        sql.SQL("CREATE INDEX IF NOT EXISTS {} ON {} (_run_id)").format(
            sql.Identifier(f"{name}_run_idx"), qualified(table)
        )
    )
    conn.execute(_GUARD_SQL)
    for trig, timing in (
        (f"{name}_no_update_delete", "BEFORE UPDATE OR DELETE ON {} FOR EACH ROW"),
        (f"{name}_no_truncate", "BEFORE TRUNCATE ON {} FOR EACH STATEMENT"),
    ):
        conn.execute(
            sql.SQL("DROP TRIGGER IF EXISTS {} ON {}").format(
                sql.Identifier(trig), qualified(table)
            )
        )
        conn.execute(
            sql.SQL("CREATE TRIGGER {} " + timing + " EXECUTE FUNCTION {}()").format(
                sql.Identifier(trig), qualified(table), _GUARD_FN
            )
        )
    conn.execute(
        sql.SQL("REVOKE UPDATE, DELETE, TRUNCATE ON {} FROM PUBLIC").format(qualified(table))
    )
    if app_role:
        role = sql.Identifier(app_role)
        conn.execute(sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(sql.Identifier(schema), role))
        conn.execute(sql.SQL("GRANT SELECT, INSERT ON {} TO {}").format(qualified(table), role))
        conn.execute(
            sql.SQL("REVOKE UPDATE, DELETE, TRUNCATE ON {} FROM {}").format(qualified(table), role)
        )
    return BronzeTable(table, tuple(c.name for c in columns), tuple(c.name for c in added))


def append_batch(
    conn: psycopg.Connection[Any],
    bronze: BronzeTable,
    rows: Iterable[Mapping[str, Any]],
    *,
    run_id: int,
    source_ref: str,
    hash_columns: Sequence[str] | None = None,
) -> int:
    """Append rows via COPY; returns the number of rows inserted.

    ``rows`` are mappings of source column to value plus ``_src_updated_at``. ``_row_hash`` is
    the SHA-256 of ``hash_columns`` (default: every source column) computed in SQL.
    """
    cols = list(bronze.columns)
    hashed = list(hash_columns) if hash_columns is not None else cols
    unknown = [c for c in hashed if c not in cols]
    if unknown:
        raise ConfigError(f"hash columns not in bronze: {', '.join(unknown)}")
    _, name = _split(bronze.table)
    temp = sql.Identifier(f"_in_{name}")
    copy_cols = [*cols, "_src_updated_at"]
    col_list = sql.SQL(", ").join(sql.Identifier(c) for c in copy_cols)
    conn.execute(
        sql.SQL("CREATE TEMP TABLE IF NOT EXISTS {} AS SELECT {} FROM {} WITH NO DATA").format(
            temp, col_list, qualified(bronze.table)
        )
    )
    conn.execute(sql.SQL("TRUNCATE {}").format(temp))
    with conn.cursor() as cur:
        with cur.copy(sql.SQL("COPY {} ({}) FROM STDIN").format(temp, col_list)) as copy:
            for row in rows:
                copy.write_row([row.get(c) for c in copy_cols])
        cur.execute(
            sql.SQL(
                "INSERT INTO {target} ({cols}, _run_id, _source_ref, _row_hash) "
                "SELECT {cols}, %(run_id)s, %(source_ref)s, {hash} FROM {temp}"
            ).format(
                target=qualified(bronze.table),
                cols=col_list,
                hash=build_row_hash(hashed),
                temp=temp,
            ),
            {"run_id": run_id, "source_ref": source_ref},
        )
        return cur.rowcount
