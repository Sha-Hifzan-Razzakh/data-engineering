"""Run a named query: validate, read inside a read-only transaction, stamp with ``AsOf``.

``run_query`` is the one entry point (SPEC section 4.3); :class:`CatalogQueryRunner` wraps it
as the :class:`~de_assist.types.QueryRunner` the workflow and the recipes runner use.

The read runs through :func:`de_core.inspect.db.read_only`, the Inspector's guard: one
transaction, ``READ ONLY``, a 10 s statement timeout, session time zone UTC, always rolled back.
Even a query this module got wrong cannot write.
"""

from __future__ import annotations

import hashlib
import math
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from datetime import datetime
from decimal import Decimal
from typing import TYPE_CHECKING, Any

import psycopg
from pydantic import ValidationError

from de_assist.data.asof import as_of_from_row, resolve_window, utc
from de_assist.data.catalog import CatalogQuery, QueryParams, catalog, get_query
from de_assist.data.errors import DataQueryError, QueryParamsError, UnknownQuery
from de_assist.data.masking import collect_pii, mask_rows, show_pii_from_env
from de_assist.types import AsOf, QueryResult, QueryRunner, QuerySpec
from de_core.inspect.db import STATEMENT_TIMEOUT, jsonable, read_only
from de_core.inspect.settings import Settings

if TYPE_CHECKING:
    from psycopg_pool import ConnectionPool

__all__ = [
    "CatalogQueryRunner",
    "DataQueryError",
    "QueryParamsError",
    "UnknownQuery",
    "database_now",
    "render",
    "run_query",
    "sha256_text",
    "to_json_value",
    "validate_params",
]

APPLICATION_NAME = "de_assist.data"


def validate_params(entry: CatalogQuery, params: Mapping[str, Any] | None) -> QueryParams:
    """``params`` checked against the query's model; :class:`QueryParamsError` if they fail."""
    try:
        return entry.params_model.model_validate(dict(params or {}))
    except ValidationError as exc:
        problems = "; ".join(
            f"{'.'.join(str(p) for p in e['loc']) or 'params'}: {e['msg']}" for e in exc.errors()
        )
        raise QueryParamsError(f"{entry.name}: {problems}") from exc


def to_json_value(value: Any) -> Any:
    """A database value as JSON: numbers stay numbers (int when whole), times ISO strings.

    ``jsonable`` keeps a ``Decimal`` as a string to stay exact; here a figure must compare as a
    number with what the answer prints, so ``numeric`` becomes ``int`` or ``float``.
    """
    if isinstance(value, Decimal):
        if not value.is_finite():
            return None
        if value == value.to_integral_value() and value.as_tuple().exponent >= 0:  # type: ignore[operator]
            return int(value)
        return float(value)
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, dict):
        return {str(k): to_json_value(v) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [to_json_value(v) for v in value]
    return jsonable(value)


def _bind(params: QueryParams, since: datetime | None, until: datetime | None) -> dict[str, Any]:
    out = params.model_dump()
    out.update(since=since, until=until, fetch_limit=params.limit + 1)
    return out


def sha256_text(text: str) -> str:
    """sha256 of a query text as run: what ``QueryResult.sql_sha256`` holds."""
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def database_now(conn: psycopg.Connection[Any]) -> datetime:
    """The database's transaction start (UTC): the ``analysed_at`` of every read."""
    row = conn.execute("SELECT now()").fetchone()
    assert row is not None
    return utc(row[0])


def render(
    conn: psycopg.Connection[Any],
    name: str,
    params: Mapping[str, Any] | None = None,
) -> tuple[str, str]:
    """The query's SQL and as-of SQL as they would run (identifiers rendered), read-only.

    For traces and tests; dynamic queries depend on which quarantine tables exist.
    """
    entry = get_query(name)
    p = validate_params(entry, params)
    with read_only(conn):
        plan = entry.plan(conn, p)
        return plan.sql.as_string(conn), plan.as_of_sql.as_string(conn)


def run_query(
    conn: psycopg.Connection[Any],
    name: str,
    params: Mapping[str, Any] | None = None,
    *,
    show_pii: bool = False,
    now: datetime | None = None,
    timeout: str = STATEMENT_TIMEOUT,
) -> QueryResult:
    """Run query ``name`` with ``params`` on an autocommit connection (SPEC 4.3).

    ``now`` replaces the database clock as the end of default windows (tests); ``analysed_at``
    is always the database's transaction start. ``QueryResult.params`` holds the validated
    params with the window actually read (``since``/``until``), so running it again reads the
    same window.
    """
    entry = get_query(name)
    p = validate_params(entry, params)
    with read_only(conn, timeout=timeout):
        analysed_at = database_now(conn)
        window = resolve_window(
            entry.window,
            since=p.since,
            until=p.until,
            days=p.days,
            as_of=p.as_of,
            now=analysed_at if now is None else now,
        )
        shown = p.model_dump(mode="json", exclude_none=True)
        if window.since is not None:
            shown["since"] = window.since.isoformat()
        if window.until is not None:
            shown["until"] = window.until.isoformat()
        plan = entry.plan(conn, p)
        text = plan.sql.as_string(conn)
        sha = sha256_text(text)
        if plan.missing or plan.skip:
            return QueryResult(
                name=entry.name,
                params=shown,
                columns=entry.columns,
                rows=(),
                row_count=0,
                truncated=False,
                as_of=AsOf(analysed_at=analysed_at),
                sql_sha256=sha,
                missing_sources=plan.missing,
            )
        bind = _bind(p, window.since, window.until)
        cur = conn.execute(plan.sql, bind)
        got = tuple(d.name for d in cur.description or ())
        if got != entry.columns:
            raise DataQueryError(f"{entry.name}: returned {got}, catalog says {entry.columns}")
        fetched = cur.fetchall()
        truncated = len(fetched) > p.limit
        rows: Sequence[Sequence[Any]] = fetched[: p.limit]
        if plan.pii and not show_pii:
            rows = mask_rows(entry.columns, rows, collect_pii(conn, plan.pii), show_pii=False)
        as_of_row = conn.execute(plan.as_of_sql, bind).fetchone()
    return QueryResult(
        name=entry.name,
        params=shown,
        columns=entry.columns,
        rows=tuple(tuple(to_json_value(v) for v in r) for r in rows),
        row_count=len(rows),
        truncated=truncated,
        as_of=as_of_from_row(analysed_at, as_of_row),
        sql_sha256=sha,
    )


class CatalogQueryRunner:
    """:class:`~de_assist.types.QueryRunner` over the catalog: one connection per call.

    Give a DSN (a new connection each call) or a ``psycopg_pool.ConnectionPool`` (create it
    with ``kwargs={"autocommit": True}``; a pooled connection that is not autocommit is
    switched to it). Use the Inspector's read-only DSN (``INSPECT_DSN``).
    """

    def __init__(
        self,
        dsn: str | None = None,
        *,
        show_pii: bool = False,
        pool: ConnectionPool[Any] | None = None,
        timeout: str = STATEMENT_TIMEOUT,
    ) -> None:
        if dsn is None and pool is None:
            raise ValueError("CatalogQueryRunner needs a dsn or a pool")
        self._dsn = dsn
        self._pool = pool
        self.show_pii = show_pii
        self._timeout = timeout

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> CatalogQueryRunner:
        """From the Inspector's settings: ``INSPECT_DSN`` and ``INSPECT_SHOW_PII``."""
        settings = Settings.from_env(env)
        if not settings.dsn:
            raise ValueError("set INSPECT_DSN (or E1BANK_DSN) to read the warehouse")
        return cls(settings.dsn, show_pii=show_pii_from_env(env))

    @property
    def timeout(self) -> str:
        """The statement timeout of every read (model-written SQL uses the same)."""
        return self._timeout

    def catalog(self) -> Sequence[QuerySpec]:
        return catalog()

    def run(self, name: str, params: Mapping[str, Any]) -> QueryResult:
        get_query(name)  # unknown names fail before a connection is opened
        with self.connection() as conn:
            return run_query(conn, name, params, show_pii=self.show_pii, timeout=self._timeout)

    @contextmanager
    def connection(self) -> Iterator[psycopg.Connection[Any]]:
        """An autocommit connection from the pool or the DSN (the caller opens ``read_only``);
        model-written SQL (``de_assist.sql.executor``) reads through the same one."""
        if self._pool is not None:
            with self._pool.connection() as conn:
                if not conn.autocommit:
                    conn.autocommit = True
                yield conn
            return
        assert self._dsn is not None
        with psycopg.connect(self._dsn, autocommit=True, application_name=APPLICATION_NAME) as conn:
            yield conn


if TYPE_CHECKING:  # mypy checks that the runner satisfies the protocol
    _runner: QueryRunner = CatalogQueryRunner("")
