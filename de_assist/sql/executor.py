"""Run validated model-written SQL with the named queries' guarantees (SPEC 16.4).

* Read-only: the read connection of the named queries (``CatalogQueryRunner.connection``) and
  the Inspector's guard ``de_core.inspect.db.read_only`` (one ``READ ONLY`` transaction, the same
  statement timeout, session time zone UTC, always rolled back), so even SQL the validator got
  wrong cannot write.
* Capped: the checked statement runs as ``SELECT * FROM (<sql>) AS q LIMIT <limit + 1>``;
  ``truncated`` is set when there were more rows than ``limit``.
* PII masked (unless ``INSPECT_SHOW_PII``): an output column is masked when its lineage
  (sqlglot, through CTEs and subqueries) reaches a PII column of a referenced table, except
  through ``count(...)`` (a count of PII values is not PII). When the lineage cannot be traced
  (the parser cannot qualify the query, or two outputs share a name) every output column whose
  name equals a PII column name of a referenced table is masked instead. PII keys inside JSON
  values are masked as for the named queries.
* JSON-safe values, as the named queries (``to_json_value``: numerics as numbers).
* Stamped: ``analysed_at`` is the transaction start; ``data_as_of`` the oldest last-written time
  over the tables read (``max(_updated_at)`` for gold, ``max(analysed_at)`` for analytics marts,
  ``max(ended_at)`` of the ``ctl.run`` rows in scope for ctl tables, all up to ``as_of``);
  ``run_ids`` the values of an output column ``run_id`` / ``_run_id``; ``business_as_of`` the
  latest ``month_start`` or ``quarter`` in the rows, else none.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import Any

import psycopg
from psycopg import sql as psql
from sqlglot import exp
from sqlglot.lineage import Node, lineage
from sqlglot.optimizer.qualify import qualify

from de_assist.config import SqlConfig
from de_assist.data.asof import MAX_RUN_IDS, business_time, utc
from de_assist.data.executor import CatalogQueryRunner, database_now, sha256_text, to_json_value
from de_assist.data.masking import MASK
from de_assist.sql import FREE_SQL
from de_assist.sql.schema import SchemaContext, TableInfo, schema_context
from de_assist.sql.validate import DIALECT, ValidatedSql, Validation, check_sql, wrap_limit
from de_assist.types import AsOf, QueryResult
from de_core.inspect.db import STATEMENT_TIMEOUT, qualified, read_only
from de_core.inspect.pii import mask_rows as mask_dict_rows

RUN_ID_COLUMNS = ("run_id", "_run_id")


# --------------------------------------------------------------------------- PII
@dataclass(frozen=True)
class Masking:
    """Which output columns are masked, whether lineage decided it, which JSON keys are PII."""

    columns: tuple[int, ...]
    traced: bool
    payload_keys: frozenset[str]


def _core(expression: exp.Expr) -> exp.Expr:
    out = expression
    while isinstance(out, exp.Alias | exp.Filter | exp.Paren):
        out = out.this
    return out


def _leaf_is_pii(node: Node, pii: Mapping[str, frozenset[str]]) -> bool:
    table = node.expression
    assert isinstance(table, exp.Table)
    fqn = f"{table.db}.{table.name}".lower()
    column = node.name.rsplit(".", 1)[-1].strip('"').lower()
    return column in pii.get(fqn, frozenset())


def _reaches_pii(node: Node, pii: Mapping[str, frozenset[str]]) -> bool:
    if isinstance(node.expression, exp.Table):
        return _leaf_is_pii(node, pii)
    if isinstance(_core(node.expression), exp.Count):
        return False  # how many PII values there are is not a PII value
    return any(_reaches_pii(d, pii) for d in node.downstream)


def pii_outputs(validated: ValidatedSql, columns: Sequence[str], schema: SchemaContext) -> Masking:
    """The output columns to mask (see the module docstring for the rule)."""
    pii = {t: schema.pii(t) for t in validated.tables}
    keys = frozenset(k for t in validated.tables for k in schema.pii_keys(t))
    if not keys:
        return Masking((), True, keys)
    by_name = tuple(i for i, c in enumerate(columns) if c in keys)
    if validated.tree is None:
        return Masking(by_name, False, keys)
    try:
        glot: dict[str, object] = dict(schema.sqlglot_schema(validated.tables))
        tree = qualify(
            validated.tree.copy(), schema=glot, dialect=DIALECT, validate_qualify_columns=False
        )
        names = list(tree.named_selects)
        if len(names) != len(columns):
            return Masking(by_name, False, keys)
        masked: list[int] = []
        traced = True
        for i, name in enumerate(names):
            if names.count(name) > 1:  # lineage goes by name: two outputs share it
                traced = False
                if columns[i] in keys:
                    masked.append(i)
            elif _reaches_pii(lineage(name, tree, schema=glot, dialect=DIALECT), pii):
                masked.append(i)
        return Masking(tuple(masked), traced, keys)
    except Exception:  # any parser gap: fall back to names, never to showing the value
        return Masking(by_name, False, keys)


def mask_values(
    rows: Sequence[Sequence[Any]], masking: Masking, *, show_pii: bool
) -> list[tuple[Any, ...]]:
    """Rows with the masked columns as ``"•••"`` (null stays null) and PII keys inside JSON
    values masked (``de_core.inspect.pii``)."""
    if show_pii or not masking.payload_keys:
        return [tuple(r) for r in rows]
    cols = set(masking.columns)
    keys = set(masking.payload_keys)
    out: list[tuple[Any, ...]] = []
    for row in rows:
        cells: list[Any] = []
        for i, value in enumerate(row):
            if i in cols:
                cells.append(None if value is None else MASK)
            elif isinstance(value, dict | list):
                cells.append(mask_dict_rows([{"": value}], keys, show_pii=False)[0][""])
            else:
                cells.append(value)
        out.append(tuple(cells))
    return out


# --------------------------------------------------------------------------- AsOf
def _last_written(
    conn: psycopg.Connection[Any],
    table: TableInfo,
    as_of: datetime | None,
    run_ids: Sequence[int],
) -> datetime | None:
    """When ``table`` was last written, as far as its own columns say (up to ``as_of``)."""
    cols = set(table.column_names)
    if table.schema == "ctl":
        query = psql.SQL(
            "SELECT max(r.ended_at) FROM ctl.run AS r"
            " WHERE (%(as_of)s::timestamptz IS NULL OR r.ended_at <= %(as_of)s)"
            " AND (cardinality(%(ids)s::bigint[]) = 0 OR r.run_id = ANY(%(ids)s::bigint[]))"
        )
        row = conn.execute(query, {"as_of": as_of, "ids": list(run_ids)}).fetchone()
        return None if row is None or row[0] is None else utc(row[0])
    for col in ("_updated_at", "analysed_at", "quarantined_at", "_ingested_at"):
        if col in cols:
            latest = psql.SQL(
                "SELECT max({c}) FROM {t}"
                " WHERE (%(as_of)s::timestamptz IS NULL OR {c} <= %(as_of)s)"
            ).format(c=psql.Identifier(col), t=qualified(table.name))
            row = conn.execute(latest, {"as_of": as_of}).fetchone()
            return None if row is None or row[0] is None else utc(row[0])
    return None


def _quarter_end(text: str) -> date | None:
    if len(text) != 6 or text[4] != "Q" or not text[:4].isdigit() or text[5] not in "1234":
        return None
    year, q = int(text[:4]), int(text[5])
    month = 3 * q
    day = 31 if month in (3, 12) else 30
    return date(year, month, day)


def _business_as_of(columns: Sequence[str], rows: Sequence[Sequence[Any]]) -> datetime | None:
    """The latest ``month_start`` (or ``quarter``) in the rows: the obvious business time."""
    found: list[date] = []
    for name, parse in (("month_start", _iso_date), ("quarter", _quarter_end)):
        if name in columns:
            i = list(columns).index(name)
            found += [d for d in (parse(str(r[i])) for r in rows if r[i] is not None) if d]
            break
    return business_time(max(found)) if found else None


def _iso_date(text: str) -> date | None:
    try:
        return date.fromisoformat(text[:10])
    except ValueError:
        return None


def _run_ids(columns: Sequence[str], rows: Sequence[Sequence[Any]]) -> list[int]:
    for name in RUN_ID_COLUMNS:
        if name in columns:
            i = list(columns).index(name)
            ids = {int(r[i]) for r in rows if isinstance(r[i], int) and not isinstance(r[i], bool)}
            return sorted(ids, reverse=True)[:MAX_RUN_IDS]
    return []


# --------------------------------------------------------------------------- running
def _execute(
    conn: psycopg.Connection[Any],
    validated: ValidatedSql,
    *,
    schema: SchemaContext,
    limit: int,
    question: str | None,
    as_of: datetime | None,
    show_pii: bool,
) -> QueryResult:
    """Inside ``read_only``: run, mask, convert, stamp."""
    analysed_at = database_now(conn)
    cur = conn.execute(wrap_limit(validated.sql, limit + 1).encode("utf-8"))
    columns = tuple(d.name for d in cur.description or ())
    fetched = cur.fetchall()
    truncated = len(fetched) > limit
    raw = fetched[:limit]
    masking = pii_outputs(validated, columns, schema)
    rows = tuple(
        tuple(to_json_value(v) for v in r) for r in mask_values(raw, masking, show_pii=show_pii)
    )
    run_ids = _run_ids(columns, rows)
    times = [
        t
        for t in (
            _last_written(conn, table, as_of, run_ids)
            for table in (schema.table(n) for n in validated.tables)
            if table is not None
        )
        if t is not None
    ]
    params: dict[str, Any] = {}
    if question:
        params["question"] = question
    if as_of is not None:
        params["as_of"] = utc(as_of).isoformat()
    params.update(
        sql=validated.sql,
        tables=list(validated.tables),
        limit=limit,
        masked=[] if show_pii else [columns[i] for i in masking.columns],
    )
    return QueryResult(
        name=FREE_SQL,
        params=params,
        columns=columns,
        rows=rows,
        row_count=len(rows),
        truncated=truncated,
        as_of=AsOf(
            analysed_at=analysed_at,
            data_as_of=min(times) if times else None,
            business_as_of=_business_as_of(columns, rows),
            run_ids=tuple(run_ids),
        ),
        sql_sha256=sha256_text(validated.sql),
        generated_sql=validated.sql,
    )


def run_validated(
    conn: psycopg.Connection[Any],
    validated: ValidatedSql,
    *,
    schema: SchemaContext,
    limit: int = 500,
    question: str | None = None,
    as_of: datetime | None = None,
    show_pii: bool = False,
    timeout: str = STATEMENT_TIMEOUT,
) -> QueryResult:
    """Run an already validated statement on an autocommit connection, read-only."""
    with read_only(conn, timeout=timeout):
        return _execute(
            conn,
            validated,
            schema=schema,
            limit=limit,
            question=question,
            as_of=as_of,
            show_pii=show_pii,
        )


def run_sql(
    conn: psycopg.Connection[Any],
    sql: str,
    *,
    config: SqlConfig,
    question: str | None = None,
    as_of: datetime | None = None,
    show_pii: bool = False,
    timeout: str = STATEMENT_TIMEOUT,
) -> QueryResult:
    """Validate ``sql`` against the schema context and run it (one read-only transaction).
    Raises :class:`~de_assist.sql.validate.SqlRejected` (with every reason) before anything
    runs, or the database's error (``psycopg.Error``) when the statement fails there."""
    with read_only(conn, timeout=timeout):
        schema = schema_context(conn, config)
        validated = check_sql(
            sql, allow=config.allow, deny_functions=config.deny_functions, tables=schema.names
        ).require()
        return _execute(
            conn,
            validated,
            schema=schema,
            limit=config.limit,
            question=question,
            as_of=None if as_of is None else as_of.astimezone(UTC),
            show_pii=show_pii,
        )


class FreeSqlRunner:
    """Model-written SQL through a :class:`CatalogQueryRunner`'s connection, PII switch and
    statement timeout: the same read path as the named queries, nothing of its own."""

    def __init__(self, query_runner: CatalogQueryRunner, config: SqlConfig) -> None:
        self.query_runner = query_runner
        self.config = config

    @property
    def show_pii(self) -> bool:
        return self.query_runner.show_pii

    @contextmanager
    def _read(self) -> Iterator[psycopg.Connection[Any]]:
        with self.query_runner.connection() as conn:
            yield conn

    def schema(self, *, refresh: bool = False) -> SchemaContext:
        """The schema context the model sees (cached; ``refresh`` rebuilds it)."""
        with self._read() as conn, read_only(conn, timeout=self.query_runner.timeout):
            return schema_context(conn, self.config, refresh=refresh)

    def check(self, sql: str) -> Validation:
        """Validate without running (``POST /sql/generate`` reports this)."""
        names = self.schema().names
        return check_sql(
            sql, allow=self.config.allow, deny_functions=self.config.deny_functions, tables=names
        )

    def run(
        self, sql: str, *, question: str | None = None, as_of: datetime | None = None
    ) -> QueryResult:
        with self._read() as conn:
            return run_sql(
                conn,
                sql,
                config=self.config,
                question=question,
                as_of=as_of,
                show_pii=self.show_pii,
                timeout=self.query_runner.timeout,
            )


__all__ = [
    "FreeSqlRunner",
    "Masking",
    "mask_values",
    "pii_outputs",
    "run_sql",
    "run_validated",
]
