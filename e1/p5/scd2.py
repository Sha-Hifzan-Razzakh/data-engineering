"""Generic SCD Type 2 maintenance for the P5 gold dimensions (practice D04).

A dimension declares its natural key, its tracked columns (a change closes the current
version and inserts the next one) and its in-place columns (a change updates the current
version). Versions are half-open date ranges ``[valid_from, valid_to)``; the current one has
``valid_to = 9999-12-31``. Closing a version sets ``valid_to`` to the run date, which is the
next version's ``valid_from``, so ranges never overlap or leave gaps (rule M03), and the
partial unique index on ``is_current`` keeps one current row per key (rule M02).

A second change on the same day as the current version's ``valid_from`` updates that version
instead of adding a zero-length one.
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

import psycopg
from psycopg import sql
from psycopg.rows import dict_row

OPEN_END = dt.date(9999, 12, 31)

Comparator = Callable[[Any, Any], bool]


def _norm(v: Any) -> Any:
    if isinstance(v, str):
        return v.strip() or None
    if isinstance(v, list | tuple):
        return tuple(_norm(x) for x in v)
    return v


def default_equal(a: Any, b: Any) -> bool:
    return bool(_norm(a) == _norm(b))


@dataclass(frozen=True)
class DimSpec:
    table: str  # schema.table
    key: str  # natural key column
    sk: str  # surrogate key column
    tracked: Mapping[str, str]  # column -> change_reason when it changes
    in_place: tuple[str, ...]
    reason_order: tuple[str, ...]  # first matching reason wins when several columns change
    equal: Mapping[str, Comparator] = field(default_factory=dict)

    @property
    def columns(self) -> tuple[str, ...]:
        return (*self.tracked, *self.in_place)

    def same(self, column: str, a: Any, b: Any) -> bool:
        return self.equal.get(column, default_equal)(a, b)

    def ident(self) -> sql.Composable:
        schema, _, table = self.table.partition(".")
        return sql.Identifier(schema, table)


@dataclass
class Scd2Result:
    new: int = 0
    versioned: int = 0
    in_place: int = 0
    closed: int = 0
    unchanged: int = 0
    reasons: dict[str, int] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        return {
            "new": self.new,
            "versioned": self.versioned,
            "in_place": self.in_place,
            "closed": self.closed,
            "unchanged": self.unchanged,
            "reasons": dict(sorted(self.reasons.items())),
        }


@dataclass(frozen=True)
class Change:
    """What :func:`diff` decided for one key."""

    kind: str  # new | version | in_place | none
    reason: str | None
    values: dict[str, Any]


def diff(
    spec: DimSpec,
    current: Mapping[str, Any] | None,
    desired: Mapping[str, Any],
    forced_reason: str | None = None,
) -> Change:
    """Compare a desired row with the current version.

    A tracked column equal within tolerance keeps its current value. ``forced_reason``
    (split, unmerged) turns any change, tracked or in place, into a new version.
    """
    values = {c: desired.get(c) for c in spec.columns}
    if current is None:
        return Change("new", "new", values)
    changed: list[str] = []
    for c in spec.tracked:
        if spec.same(c, current.get(c), values[c]):
            values[c] = current.get(c)
        else:
            changed.append(c)
    in_place = [c for c in spec.in_place if not spec.same(c, current.get(c), values[c])]
    if changed:
        reasons = {spec.tracked[c] for c in changed}
        reason = forced_reason or next(r for r in spec.reason_order if r in reasons)
        return Change("version", reason, values)
    if in_place:
        if forced_reason:
            return Change("version", forced_reason, values)
        return Change("in_place", None, values)
    return Change("none", None, values)


def load_current(conn: psycopg.Connection, spec: DimSpec) -> dict[Any, dict[str, Any]]:
    cols = sql.SQL(", ").join(
        sql.Identifier(c) for c in (spec.sk, spec.key, "version", "valid_from", *spec.columns)
    )
    query = sql.SQL("SELECT {} FROM {} WHERE is_current AND {} > 0").format(
        cols, spec.ident(), sql.Identifier(spec.sk)
    )
    with conn.cursor(row_factory=dict_row) as cur:
        return {r[spec.key]: r for r in cur.execute(query).fetchall()}


def apply(
    conn: psycopg.Connection,
    spec: DimSpec,
    desired: Mapping[Any, Mapping[str, Any]],
    run_id: int,
    run_date: dt.date,
    *,
    forced: Mapping[Any, str] | None = None,
    close_missing: bool = True,
) -> Scd2Result:
    """Bring the dimension in line with ``desired`` (key -> row). Caller owns the transaction.

    ``close_missing`` closes the current version of keys no longer desired, with no new
    version (the record left every source).
    """
    forced = forced or {}
    current = load_current(conn, spec)
    result = Scd2Result()
    table = spec.ident()
    sk = sql.Identifier(spec.sk)
    ins_cols = (spec.key, "version", *spec.columns, "valid_from", "valid_to", "is_current")
    insert = sql.SQL("INSERT INTO {} ({}, change_reason, _run_id) VALUES ({}, %s, %s)").format(
        table,
        sql.SQL(", ").join(sql.Identifier(c) for c in ins_cols),
        sql.SQL(", ").join(sql.Placeholder() for _ in ins_cols),
    )
    close = sql.SQL(
        "UPDATE {} SET valid_to = %s, is_current = false, _run_id = %s, _updated_at = now() "
        "WHERE {} = %s"
    ).format(table, sk)

    def _set(columns: Sequence[str], with_reason: bool) -> sql.Composed:
        parts: list[sql.Composable] = [
            sql.SQL("{} = %s").format(sql.Identifier(c)) for c in columns
        ]
        if with_reason:
            parts.append(sql.SQL("change_reason = %s"))
        parts.append(sql.SQL("_run_id = %s, _updated_at = now()"))
        return sql.SQL("UPDATE {} SET {} WHERE {} = %s").format(
            table, sql.SQL(", ").join(parts), sk
        )

    def _count(reason: str | None) -> None:
        if reason:
            result.reasons[reason] = result.reasons.get(reason, 0) + 1

    with conn.cursor() as cur:
        for k in sorted(desired, key=str):
            cur_row = current.get(k)
            change = diff(spec, cur_row, desired[k], forced.get(k))
            if change.kind == "none":
                result.unchanged += 1
                continue
            if change.kind == "in_place":
                assert cur_row is not None
                cur.execute(
                    _set(spec.in_place, False),
                    [*(change.values[c] for c in spec.in_place), run_id, cur_row[spec.sk]],
                )
                result.in_place += 1
                continue
            if change.kind == "new":
                row = [k, 1, *(change.values[c] for c in spec.columns), run_date, OPEN_END, True]
                cur.execute(insert, [*row, change.reason, run_id])
                result.new += 1
                _count(change.reason)
                continue
            assert cur_row is not None
            if cur_row["valid_from"] >= run_date:
                # Same-day re-run: overwrite the version that started today.
                cur.execute(
                    _set(spec.columns, True),
                    [
                        *(change.values[c] for c in spec.columns),
                        change.reason,
                        run_id,
                        cur_row[spec.sk],
                    ],
                )
            else:
                cur.execute(close, (run_date, run_id, cur_row[spec.sk]))
                row = [
                    k,
                    cur_row["version"] + 1,
                    *(change.values[c] for c in spec.columns),
                    run_date,
                    OPEN_END,
                    True,
                ]
                cur.execute(insert, [*row, change.reason, run_id])
            result.versioned += 1
            _count(change.reason)
        if close_missing:
            for k in sorted(set(current) - set(desired), key=str):
                cur_row = current[k]
                end = max(run_date, cur_row["valid_from"])
                cur.execute(close, (end, run_id, cur_row[spec.sk]))
                result.closed += 1
    return result


# --------------------------------------------------------------------------- rules M02, M03


def check_m02(conn: psycopg.Connection, spec: DimSpec) -> list[Any]:
    """Keys with more than one current version, or whose current version isn't the latest."""
    query = sql.SQL(
        "SELECT {k} FROM {t} GROUP BY {k} "
        "HAVING count(*) FILTER (WHERE is_current) > 1 "
        "OR (bool_or(is_current) AND max(version) <> max(version) FILTER (WHERE is_current)) "
        "ORDER BY 1"
    ).format(k=sql.Identifier(spec.key), t=spec.ident())
    return [r[0] for r in conn.execute(query).fetchall()]


def check_m03(conn: psycopg.Connection, spec: DimSpec) -> list[Any]:
    """Keys whose versions overlap, leave a gap, or skip a version number."""
    query = sql.SQL(
        "SELECT DISTINCT {k} FROM (SELECT {k}, version, valid_from, "
        "lag(valid_to) OVER w AS prev_to, lag(version) OVER w AS prev_version "
        "FROM {t} WINDOW w AS (PARTITION BY {k} ORDER BY version)) v "
        "WHERE (prev_to IS NOT NULL AND prev_to <> valid_from) "
        "OR (prev_version IS NOT NULL AND prev_version <> version - 1) "
        "OR (prev_version IS NULL AND version <> 1) ORDER BY 1"
    ).format(k=sql.Identifier(spec.key), t=spec.ident())
    return [r[0] for r in conn.execute(query).fetchall()]
