"""Compare what tables hold before and after a migration, row by row.

Each column is checksummed together with the primary key, so values that moved to another row
count as changed. Where checksums differ the values are read and compared: ``1.5`` and ``1.50``
are the same number, a rounded one is not.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Any

import psycopg
from psycopg import sql

from de_migrate.change import ChangeSpec

Conn = psycopg.Connection[Any]


@dataclass(frozen=True)
class TableShape:
    columns: tuple[str, ...]
    key: tuple[str, ...]


def read_shapes(conn: Conn) -> dict[str, TableShape]:
    """Every table that holds data (partitions are read through their parent)."""
    rows = conn.execute(
        """SELECT n.nspname || '.' || c.relname,
                  array_agg(a.attname::text ORDER BY a.attnum),
                  (SELECT array_agg(k.attname::text ORDER BY array_position(x.indkey, k.attnum))
                     FROM pg_index x
                     JOIN pg_attribute k ON k.attrelid = c.oid AND k.attnum = ANY (x.indkey)
                    WHERE x.indrelid = c.oid AND x.indisprimary)
             FROM pg_class c
             JOIN pg_namespace n ON n.oid = c.relnamespace
             JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
            WHERE c.relkind IN ('r', 'p') AND NOT c.relispartition
              AND n.nspname !~ '^pg_' AND n.nspname NOT IN ('information_schema', 'stage')
              AND NOT (n.nspname = 'public' AND c.relname = 'alembic_version')
            GROUP BY n.nspname, c.relname, c.oid"""
    ).fetchall()
    return {r[0]: TableShape(tuple(r[1]), tuple(r[2] or ())) for r in rows}


def _table(name: str) -> sql.Identifier:
    return sql.Identifier(*name.split(".", 1))


def _checksums(
    conn: Conn, table: str, key: Collection[str], columns: Collection[str]
) -> tuple[int, dict[str, Any]]:
    keys = [sql.Identifier(k) for k in key]
    parts = [
        sql.SQL("sum(hashtextextended(ROW({})::text, 0)::numeric)").format(
            sql.SQL(", ").join([*keys, sql.Identifier(c)])
        )
        for c in columns
    ]
    row = conn.execute(
        sql.SQL("SELECT {} FROM {}").format(
            sql.SQL(", ").join([sql.SQL("count(*)"), *parts]), _table(table)
        )
    ).fetchone()
    assert row is not None
    return int(row[0]), dict(zip(columns, row[1:], strict=True))


def _values(conn: Conn, table: str, key: Collection[str], column: str) -> list[Any]:
    """(key..., value) as text, in key order (in value order when there is no key)."""
    cols = [sql.SQL("{}::text").format(sql.Identifier(c)) for c in (*key, column)]
    order = sql.SQL(", ").join(sql.SQL(str(i + 1)) for i in range(max(len(key), 1)))
    return conn.execute(
        sql.SQL("SELECT {} FROM {} ORDER BY {}").format(
            sql.SQL(", ").join(cols), _table(table), order
        )
    ).fetchall()


def _same(a: str | None, b: str | None) -> bool:
    if a == b:
        return True
    if a is None or b is None:
        return False
    try:
        return Decimal(a) == Decimal(b)
    except InvalidOperation:
        return False


def _differences(before: list[Any], after: list[Any]) -> tuple[int, str]:
    pairs = [
        (x[-1], y[-1])
        for x, y in zip(before, after, strict=True)
        if x[:-1] != y[:-1] or not _same(x[-1], y[-1])
    ]
    return len(pairs), (f"for example {pairs[0][0]} became {pairs[0][1]}" if pairs else "")


def compare_data(
    before_dsn: str,
    after_dsn: str,
    change: ChangeSpec,
    *,
    unchecked: Mapping[str, Collection[str]] | None = None,
) -> tuple[list[str], list[str]]:
    """(problems, notes) between a database before and after a migration.

    ``change`` says what may differ. ``unchecked`` lists columns whose values are not compared
    at all: after a downgrade, the ones whose data the change gave up.
    """
    skip = unchecked or {}
    issues: list[str] = []
    notes: list[str] = []
    with (
        psycopg.connect(before_dsn, autocommit=True) as old,
        psycopg.connect(after_dsn, autocommit=True) as new,
    ):
        shapes, after = read_shapes(old), read_shapes(new)
        for table in sorted(
            (change.renames.keys() | change.drops.keys() | change.value_changes.keys())
            - shapes.keys()
        ):
            issues.append(f"{table}: named in the change file but not in the database")
        for table, shape in sorted(shapes.items()):
            if table not in after:
                issues.append(f"{table}: the table is gone")
                continue
            skipped = skip.get(table, ())
            _compare_table(old, new, table, shape, after[table], change, skipped, issues, notes)
        notes += [f"{t}: new table" for t in sorted(after.keys() - shapes.keys())]
    return issues, notes


def _compare_table(
    old: Conn,
    new: Conn,
    table: str,
    shape: TableShape,
    after: TableShape,
    change: ChangeSpec,
    unchecked: Collection[str],
    issues: list[str],
    notes: list[str],
) -> None:
    renames: Mapping[str, str] = change.renames.get(table, {})
    drops = set(change.drops.get(table, ()))
    allowed: Mapping[str, int] = change.value_changes.get(table, {})
    for col in sorted((renames.keys() | drops | allowed.keys()) - set(shape.columns)):
        issues.append(f"{table}.{col}: named in the change file but not in the table")
    now = {c: renames.get(c, c) for c in shape.columns}
    for col in shape.columns:
        present = now[col] in after.columns
        if col in drops:
            if present:
                issues.append(f"{table}.{col}: declared as dropped but still there")
        elif not present:
            what = f"renamed to {now[col]}, which does not exist" if col in renames else "gone"
            issues.append(f"{table}.{col}: {what}, and the change file does not say so")
        elif col in renames and col in after.columns:
            issues.append(f"{table}.{col}: renamed, but the old column is still there")
    for col in sorted(set(after.columns) - set(now.values())):
        notes.append(f"{table}.{col}: new column")

    kept = [c for c in shape.columns if c not in drops | set(unchecked) and now[c] in after.columns]
    key = [k for k in shape.key if k in kept]
    n_old, sums_old = _checksums(old, table, key, kept)
    n_new, sums_new = _checksums(new, table, [now[k] for k in key], [now[c] for c in kept])
    if n_old != n_new:
        issues.append(f"{table}: {n_old} rows before, {n_new} after")
        return
    for col in kept:
        found, example = 0, ""
        if sums_old[col] != sums_new[now[col]]:
            found, example = _differences(
                _values(old, table, key, col), _values(new, table, [now[k] for k in key], now[col])
            )
        expected = allowed.get(col, 0)
        if found != expected:
            issues.append(
                f"{table}.{col}: {found} of {n_old} values changed, {expected} declared"
                + (f" ({example})" if example else "")
            )
        elif found:
            notes.append(f"{table}.{col}: {found} values changed, as declared")
