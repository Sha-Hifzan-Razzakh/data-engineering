"""Land raw API records in append-only bronze tables.

Each bronze row holds the natural key pulled out of the record, the whole record as
``payload`` (jsonb) so no field is ever lost, and the audit columns from the P2 columns
tab: ``_run_id``, ``_ingested_at``, ``_source_ref``, ``_row_hash``, ``_interval_start`` and
``_interval_end``.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Iterable, Mapping, Sequence
from datetime import datetime
from typing import Any

import psycopg
from psycopg import sql

from de_core.errors import ConfigError
from de_core.extract.http_json import get_path

_IDENT = re.compile(r"^[a-z_][a-z0-9_]*$")


def _ident(name: str, what: str) -> str:
    if not _IDENT.match(name):
        raise ConfigError(f"{what} {name!r} must be lower_snake_case")
    return name


def _table(qualified_name: str) -> sql.Identifier:
    schema, _, table = qualified_name.partition(".")
    if not table:
        raise ConfigError(f"bronze table {qualified_name!r} must be schema.table")
    return sql.Identifier(_ident(schema, "schema"), _ident(table, "table"))


def record_hash(record: Mapping[str, Any]) -> str:
    """SHA-256 of the record's canonical JSON (sorted keys, compact separators)."""
    canonical = json.dumps(record, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(canonical.encode()).hexdigest()


def ensure_bronze_table(conn: psycopg.Connection, table: str, key_columns: Sequence[str]) -> None:
    """Create the bronze table if it doesn't exist (key columns are text, untyped as received)."""
    keys = [sql.SQL("{} text").format(sql.Identifier(_ident(k, "key column"))) for k in key_columns]
    columns = [
        *keys,
        sql.SQL("payload jsonb NOT NULL"),
        sql.SQL("_run_id bigint NOT NULL"),
        sql.SQL("_ingested_at timestamptz NOT NULL DEFAULT now()"),
        sql.SQL("_source_ref text NOT NULL"),
        sql.SQL("_row_hash char(64) NOT NULL"),
        sql.SQL("_interval_start timestamptz"),
        sql.SQL("_interval_end timestamptz"),
    ]
    conn.execute(
        sql.SQL("CREATE TABLE IF NOT EXISTS {} ({})").format(
            _table(table), sql.SQL(", ").join(columns)
        )
    )
    conn.execute(
        sql.SQL("CREATE INDEX IF NOT EXISTS {} ON {} (_run_id)").format(
            sql.Identifier(f"{table.partition('.')[2]}_run_idx"), _table(table)
        )
    )


def land_records(
    conn: psycopg.Connection,
    table: str,
    records: Iterable[Mapping[str, Any]],
    *,
    key_fields: Mapping[str, str],
    run_id: int,
    source_ref: str,
    interval: tuple[datetime, datetime] | None = None,
) -> int:
    """Append ``records`` with ``COPY`` and return the row count.

    ``key_fields`` maps each key column to the JSON path it is read from.
    """
    key_columns = [_ident(k, "key column") for k in key_fields]
    columns = [
        *key_columns,
        "payload",
        "_run_id",
        "_source_ref",
        "_row_hash",
        "_interval_start",
        "_interval_end",
    ]
    start, end = interval if interval else (None, None)
    stmt = sql.SQL("COPY {} ({}) FROM STDIN").format(
        _table(table), sql.SQL(", ").join(sql.Identifier(c) for c in columns)
    )
    count = 0
    with conn.cursor() as cur, cur.copy(stmt) as copy:
        for record in records:
            keys = [get_path(record, path) for path in key_fields.values()]
            copy.write_row(
                [
                    *(None if k is None else str(k) for k in keys),
                    json.dumps(record, default=str),
                    run_id,
                    source_ref,
                    record_hash(record),
                    start,
                    end,
                ]
            )
            count += 1
    return count
