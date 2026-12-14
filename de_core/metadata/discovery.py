"""Metadata extraction, table discovery and column projection.

* ``read_columns`` / ``read_primary_key``: what a table actually has, from the catalog.
* ``discover_tables``: which tables a pipeline should consider (include/exclude globs).
* ``filter_columns``: drop columns matching ``exclude_columns_matching`` regexes.
* ``projection``: the ordered source columns an entity's mapping needs.
* ``compare_schema``: what changed between the mapping and the live table (schema drift).
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from fnmatch import fnmatchcase

import psycopg

from de_core.config.models import Discovery, Entity
from de_core.errors import SchemaDriftError


@dataclass(frozen=True)
class ColumnInfo:
    """One column as the catalog describes it."""

    name: str
    data_type: str  # full type with modifiers, e.g. numeric(12,2)
    nullable: bool
    ordinal: int


@dataclass(frozen=True)
class SchemaDiff:
    """Differences between an entity's mapping and the live source table."""

    missing: list[str] = field(default_factory=list)  # mapped but not in the table
    new: list[str] = field(default_factory=list)  # in the table, not mapped
    new_nullable: list[str] = field(default_factory=list)
    retyped: dict[str, tuple[str, str]] = field(default_factory=dict)  # name: (expected, actual)

    @property
    def breaking(self) -> bool:
        return bool(self.missing or self.retyped)


_COLUMNS_SQL = """
SELECT a.attname, format_type(a.atttypid, a.atttypmod), NOT a.attnotnull, a.attnum
FROM pg_catalog.pg_attribute a
JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = %s AND c.relname = %s AND a.attnum > 0 AND NOT a.attisdropped
ORDER BY a.attnum
"""

_PK_SQL = """
SELECT a.attname
FROM pg_catalog.pg_index i
JOIN pg_catalog.pg_class c ON c.oid = i.indrelid
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, pos) ON true
JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum
WHERE n.nspname = %s AND c.relname = %s AND i.indisprimary
ORDER BY k.pos
"""

_TABLES_SQL = """
SELECT table_name FROM information_schema.tables
WHERE table_schema = %s AND table_type = 'BASE TABLE'
ORDER BY table_name
"""


def read_columns(conn: psycopg.Connection, schema: str, table: str) -> list[ColumnInfo]:
    """Columns of ``schema.table`` in ordinal order; empty if the table doesn't exist."""
    rows = conn.execute(_COLUMNS_SQL, (schema, table)).fetchall()
    return [ColumnInfo(str(r[0]), str(r[1]), bool(r[2]), int(r[3])) for r in rows]


def read_primary_key(conn: psycopg.Connection, schema: str, table: str) -> list[str]:
    """Primary-key columns of ``schema.table`` in key order."""
    return [str(r[0]) for r in conn.execute(_PK_SQL, (schema, table)).fetchall()]


def match_tables(names: list[str], discovery: Discovery) -> list[str]:
    """Apply include/exclude globs to a list of table names (sorted, deduplicated)."""
    selected = {
        n
        for n in names
        if any(fnmatchcase(n, p) for p in discovery.include_tables)
        and not any(fnmatchcase(n, p) for p in discovery.exclude_tables)
    }
    return sorted(selected)


def discover_tables(conn: psycopg.Connection, schema: str, discovery: Discovery) -> list[str]:
    """Base tables in ``schema`` selected by the discovery filters."""
    names = [str(r[0]) for r in conn.execute(_TABLES_SQL, (schema,)).fetchall()]
    return match_tables(names, discovery)


def filter_columns(columns: list[ColumnInfo], patterns: list[str]) -> list[ColumnInfo]:
    """Drop columns whose name matches any ``exclude_columns_matching`` regex."""
    compiled = [re.compile(p) for p in patterns]
    return [c for c in columns if not any(rx.search(c.name) for rx in compiled)]


def projection(entity: Entity, available: list[ColumnInfo] | None = None) -> list[str]:
    """Ordered, unique source columns the entity's mapping reads.

    With ``available`` given, raises :class:`SchemaDriftError` naming any mapped column the
    live table no longer has.
    """
    ordered: list[str] = []
    for column in entity.columns:
        for name in column.source_columns:
            if name not in ordered:
                ordered.append(name)
    if available is not None:
        have = {c.name for c in available}
        missing = [c for c in ordered if c not in have]
        if missing:
            raise SchemaDriftError(
                f"{entity.source_table}: mapped columns missing from source: {', '.join(missing)}"
            )
    return ordered


def _normalise_type(t: str) -> str:
    return re.sub(r"\s+", " ", t.strip().lower()).replace("character varying", "varchar")


def compare_schema(
    entity: Entity,
    available: list[ColumnInfo],
    expected_types: dict[str, str] | None = None,
    *,
    ignore: list[str] | None = None,
) -> SchemaDiff:
    """Compare the mapping (and optional expected source types) with the live table."""
    mapped = projection(entity)
    have = {c.name: c for c in available}
    ignored = set(ignore or [])
    missing = [c for c in mapped if c not in have]
    new_cols = [c for c in available if c.name not in mapped and c.name not in ignored]
    retyped: dict[str, tuple[str, str]] = {}
    for name, expected in (expected_types or {}).items():
        actual = have.get(name)
        if actual is not None and _normalise_type(expected) != _normalise_type(actual.data_type):
            retyped[name] = (expected, actual.data_type)
    return SchemaDiff(
        missing=missing,
        new=[c.name for c in new_cols],
        new_nullable=[c.name for c in new_cols if c.nullable],
        retyped=retyped,
    )
