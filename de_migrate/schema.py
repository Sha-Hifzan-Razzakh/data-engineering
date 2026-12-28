"""Read a database's structure and compare two of them by name.

Column position is ignored: ``ALTER TABLE ... ADD COLUMN`` always puts a column last, so a
migrated table and a freshly created one legitimately differ in order. Constraint and index
names are compared, because a later migration that names one must find it in every database.
"""

from __future__ import annotations

from typing import Any

import psycopg

#: Staging tables are dropped and rebuilt by the engine, so their state says nothing.
_SCOPE = """n.nspname !~ '^pg_' AND n.nspname NOT IN ('information_schema', 'stage')
       AND NOT (n.nspname = 'public' AND c.relname = 'alembic_version')"""

_QUERIES: dict[str, str] = {
    "table": f"""
        SELECT n.nspname || '.' || c.relname,
               c.relkind::text || ' ' || c.relpersistence::text
               || ' replica=' || c.relreplident::text
               || coalesce(' ' || pg_get_partkeydef(c.oid), '')
          FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE c.relkind IN ('r', 'p') AND {_SCOPE}""",
    "column": f"""
        SELECT n.nspname || '.' || c.relname || '.' || a.attname,
               format_type(a.atttypid, a.atttypmod)
               || CASE WHEN a.attnotnull THEN ' not null' ELSE '' END
               || CASE a.attidentity WHEN '' THEN '' ELSE ' identity ' || a.attidentity::text END
               || CASE a.attgenerated WHEN '' THEN '' ELSE ' generated' END
               || coalesce(' default ' || pg_get_expr(d.adbin, d.adrelid), '')
          FROM pg_attribute a
          JOIN pg_class c ON c.oid = a.attrelid
          JOIN pg_namespace n ON n.oid = c.relnamespace
          LEFT JOIN pg_attrdef d ON d.adrelid = c.oid AND d.adnum = a.attnum
         WHERE c.relkind IN ('r', 'p') AND NOT c.relispartition
           AND a.attnum > 0 AND NOT a.attisdropped AND {_SCOPE}""",
    "constraint": f"""
        SELECT n.nspname || '.' || c.relname || '.' || k.conname,
               pg_get_constraintdef(k.oid) || CASE WHEN k.convalidated THEN '' ELSE ' (no)' END
          FROM pg_constraint k
          JOIN pg_class c ON c.oid = k.conrelid
          JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE NOT c.relispartition AND {_SCOPE}""",
    "index": f"""
        SELECT n.nspname || '.' || i.relname,
               pg_get_indexdef(i.oid) || CASE WHEN x.indisvalid THEN '' ELSE ' (invalid)' END
          FROM pg_index x
          JOIN pg_class i ON i.oid = x.indexrelid
          JOIN pg_class c ON c.oid = x.indrelid
          JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE {_SCOPE}""",
    "view": f"""
        SELECT n.nspname || '.' || c.relname, c.relkind::text || ' ' || pg_get_viewdef(c.oid)
          FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE c.relkind IN ('v', 'm') AND {_SCOPE}""",
    "trigger": f"""
        SELECT n.nspname || '.' || c.relname || '.' || t.tgname,
               t.tgenabled::text || ' ' || pg_get_triggerdef(t.oid)
          FROM pg_trigger t
          JOIN pg_class c ON c.oid = t.tgrelid
          JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE NOT t.tgisinternal AND {_SCOPE}""",
    "function": """
        SELECT n.nspname || '.' || p.proname || '(' || pg_get_function_identity_arguments(p.oid)
               || ')', pg_get_functiondef(p.oid)
          FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
         WHERE p.prokind IN ('f', 'p')
           AND n.nspname !~ '^pg_' AND n.nspname NOT IN ('information_schema', 'stage')""",
}

Schema = dict[tuple[str, str], str]


def read_schema(dsn: str) -> Schema:
    """Every object of the database: (kind, name) -> definition."""
    out: Schema = {}
    with psycopg.connect(dsn, autocommit=True) as conn:
        for kind, query in _QUERIES.items():
            for name, definition in conn.execute(query.encode()):
                out[(kind, str(name))] = str(definition)
    return out


def compare(left: Schema, right: Schema, left_name: str, right_name: str) -> list[str]:
    """One line per object that exists on one side only or is defined differently."""
    out = []
    for key in sorted(left.keys() | right.keys()):
        kind, name = key
        a, b = left.get(key), right.get(key)
        if a == b:
            continue
        if a is None or b is None:
            out.append(f"{kind} {name}: only in the {left_name if b is None else right_name}")
        elif len(a) + len(b) > 200:
            out.append(f"{kind} {name}: defined differently")
        else:
            out.append(f"{kind} {name}: {left_name} has [{a}], {right_name} has [{b}]")
    return out


def storage(dsn: str) -> dict[int, tuple[str, int]]:
    """oid -> (table, storage file). A changed file after a migration means a full rewrite.

    A copy made with ``CREATE DATABASE ... TEMPLATE`` keeps both numbers, so a copy can be
    compared with its original.
    """
    with psycopg.connect(dsn, autocommit=True) as conn:
        rows: list[Any] = conn.execute(
            f"""SELECT c.oid::bigint, n.nspname || '.' || c.relname, pg_relation_filenode(c.oid)
                  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                 WHERE c.relkind = 'r' AND {_SCOPE}""".encode()
        ).fetchall()
    return {int(oid): (str(name), int(node)) for oid, name, node in rows}


def rewritten(before: dict[int, tuple[str, int]], after: dict[int, tuple[str, int]]) -> list[str]:
    """Tables whose storage was rewritten; the lock lasts as long as the rewrite."""
    return sorted(
        name for oid, (name, node) in after.items() if oid in before and before[oid][1] != node
    )
