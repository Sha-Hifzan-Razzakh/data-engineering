"""Postgres source: one consistent snapshot, watermark windows, keyset pagination.

Every entity of a run is read inside ONE read-only transaction (:class:`SourceSnapshot`) at the
configured isolation level (``repeatable_read`` by default), so all tables reflect the same
moment even while the source keeps writing. Rows are read in pages ordered by
``(updated_at, primary key)``: each page starts strictly after the last key of the previous one,
so no row is read twice or skipped. Only mapped source columns are projected, and the entity's
``source_filter`` runs inside Postgres.

The watermark window is ``(last_value - overlap, cutoff]`` where ``cutoff`` is the snapshot's
transaction timestamp. The overlap re-reads recent rows on the next run, which covers rows whose
``updated_at`` was stamped before the cutoff but whose transaction committed after the snapshot.
Re-read rows are harmless: silver MERGE skips unchanged ones.
"""

from __future__ import annotations

import logging
from collections.abc import Iterator, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from types import TracebackType
from typing import Any

import psycopg
from psycopg import IsolationLevel, sql
from psycopg.rows import dict_row

from de_core.config.models import Discovery, Extraction, ResolvedEntity
from de_core.errors import ConfigError
from de_core.extract.base import BaseSource, Record, register_source
from de_core.metadata import (
    ColumnInfo,
    compare_schema,
    filter_columns,
    projection,
    read_columns,
    read_primary_key,
)

log = logging.getLogger(__name__)

#: Column added to every extracted record: the row's watermark value (or the cutoff for full loads).
SRC_UPDATED_AT = "_src_updated_at"

_ISOLATION = {
    "read_committed": IsolationLevel.READ_COMMITTED,
    "repeatable_read": IsolationLevel.REPEATABLE_READ,
    "serializable": IsolationLevel.SERIALIZABLE,
}


@dataclass(frozen=True)
class WatermarkWindow:
    """Rows with ``low < column <= high`` (``low`` None means from the beginning)."""

    column: str
    low: datetime | None
    high: datetime


def compute_window(
    column: str, last_value: str | None, overlap: timedelta, cutoff: datetime
) -> WatermarkWindow:
    """The window for this run: ``(last_value - overlap, cutoff]``."""
    if last_value is None:
        return WatermarkWindow(column, None, cutoff)
    try:
        last = datetime.fromisoformat(last_value)
    except ValueError as exc:
        raise ConfigError(f"watermark value {last_value!r} is not an ISO timestamp") from exc
    if last.tzinfo is None:
        raise ConfigError(f"watermark value {last_value!r} has no time zone")
    return WatermarkWindow(column, last - overlap, cutoff)


def build_page_query(
    *,
    schema: str,
    table: str,
    columns: Sequence[str],
    key_columns: Sequence[str],
    watermark_column: str | None,
    source_filter: str | None,
    has_low: bool,
    after: bool,
) -> sql.Composed:
    """One page of a keyset scan.

    Parameters are named: ``low`` and ``high`` (watermark window), ``k0..kN`` (last key of the
    previous page, only when ``after``) and ``limit``. The statement text depends only on the
    flags, so each of the few variants is prepared once on the server.
    """
    if not key_columns:
        raise ConfigError(f"{schema}.{table}: keyset pagination needs at least one key column")
    preds: list[sql.Composable] = []
    if source_filter:
        preds.append(sql.SQL("({})").format(sql.SQL(source_filter)))
    if watermark_column is not None:
        wm = sql.Identifier(watermark_column)
        if has_low:
            preds.append(sql.SQL("{} > %(low)s").format(wm))
        preds.append(sql.SQL("{} <= %(high)s").format(wm))
    keys = sql.SQL(", ").join(sql.Identifier(k) for k in key_columns)
    if after:
        params = sql.SQL(", ").join(sql.Placeholder(f"k{i}") for i in range(len(key_columns)))
        preds.append(sql.SQL("({}) > ({})").format(keys, params))
    where = sql.SQL(" WHERE {}").format(sql.SQL(" AND ").join(preds)) if preds else sql.SQL("")
    return sql.SQL("SELECT {cols} FROM {table}{where} ORDER BY {keys} LIMIT %(limit)s").format(
        cols=sql.SQL(", ").join(sql.Identifier(c) for c in columns),
        table=sql.Identifier(schema, table),
        where=where,
        keys=keys,
    )


class SourceSnapshot:
    """One read-only transaction shared by every entity extracted in a run.

    The snapshot is taken on entry by reading the transaction timestamp, which becomes the run's
    watermark ``cutoff``; ``snapshot_id`` (``pg_current_snapshot()``) is kept for the run log.
    """

    def __init__(
        self,
        dsn: str,
        *,
        isolation: str = "repeatable_read",
        application_name: str = "de_core.extract",
    ) -> None:
        if isolation not in _ISOLATION:
            raise ConfigError(f"unknown isolation {isolation!r}")
        self._dsn = dsn
        self._isolation = isolation
        self._application_name = application_name
        self._conn: psycopg.Connection[Any] | None = None
        self.cutoff: datetime | None = None
        self.snapshot_id: str | None = None

    @property
    def conn(self) -> psycopg.Connection[Any]:
        if self._conn is None:
            raise RuntimeError("SourceSnapshot is not open")
        return self._conn

    @property
    def isolation(self) -> str:
        return self._isolation

    def __enter__(self) -> SourceSnapshot:
        conn = psycopg.connect(self._dsn, application_name=self._application_name)
        conn.isolation_level = _ISOLATION[self._isolation]
        conn.read_only = True
        row = conn.execute("SELECT now(), pg_current_snapshot()::text").fetchone()
        assert row is not None
        self._conn, self.cutoff, self.snapshot_id = conn, row[0], str(row[1])
        log.info(
            "source snapshot open",
            extra={"isolation": self._isolation, "cutoff": str(self.cutoff)},
        )
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        if self._conn is not None:
            try:
                self._conn.rollback()  # read-only: nothing to commit
            finally:
                self._conn.close()
                self._conn = None


@dataclass
class ExtractStats:
    """What one entity's extraction read."""

    pages: int = 0
    rows: int = 0
    new_columns: list[str] = field(default_factory=list)


class PostgresSource(BaseSource):
    """Keyset scan of one entity's source table inside a :class:`SourceSnapshot`."""

    def __init__(
        self,
        *,
        snapshot: SourceSnapshot,
        schema: str,
        entity: ResolvedEntity,
        discovery: Discovery | None = None,
        extraction: Extraction | None = None,
        last_watermark: str | None = None,
    ) -> None:
        self.snapshot = snapshot
        self.schema = schema
        self.entity = entity
        self.discovery = discovery or Discovery()
        self.extraction = extraction or Extraction()
        self.stats = ExtractStats()
        conn = snapshot.conn
        table = entity.entity.source_table
        live = read_columns(conn, schema, table)
        if not live:
            raise ConfigError(f"source table {schema}.{table} does not exist")
        available = filter_columns(live, self.discovery.exclude_columns_matching)
        self.mapped = projection(entity.entity, available)  # raises SchemaDriftError if missing
        diff = compare_schema(
            entity.entity, available, ignore=[c.name for c in live if c not in available]
        )
        self.stats.new_columns = diff.new_nullable
        self.primary_key = read_primary_key(conn, schema, table)
        if not self.primary_key:
            raise ConfigError(f"source table {schema}.{table} has no primary key")
        self.window = self._window(live, last_watermark)
        self.key_columns = self._key_columns()
        needed = [*self.key_columns, *([self.window.column] if self.window else [])]
        extra = [c for c in dict.fromkeys(needed) if c not in self.mapped]
        self.select_columns = [*self.mapped, *extra]
        self.source_types = {c.name: c.data_type for c in live}

    def _window(self, live: list[ColumnInfo], last_watermark: str | None) -> WatermarkWindow | None:
        cutoff = self.snapshot.cutoff
        assert cutoff is not None
        if self.entity.load_type != "watermark":
            return None
        wm = self.entity.watermark
        assert wm is not None  # guaranteed by config validation for watermark loads
        if wm.column not in {c.name for c in live}:
            raise ConfigError(
                f"{self.schema}.{self.entity.entity.source_table} has no watermark column "
                f"{wm.column!r}"
            )
        return compute_window(wm.column, last_watermark, wm.overlap, cutoff)

    def _key_columns(self) -> list[str]:
        """Keyset order: ``page_by`` (``pk`` expands to the primary key), always ending unique."""
        if self.window is None:
            return list(self.primary_key)  # full loads page by key only
        keys: list[str] = []
        for token in self.extraction.page_by:
            for name in self.primary_key if token == "pk" else [token]:
                if name not in keys:
                    keys.append(name)
        for name in self.primary_key:
            if name not in keys:
                keys.append(name)
        return keys

    def page_query(self, *, after: bool) -> sql.Composed:
        return build_page_query(
            schema=self.schema,
            table=self.entity.entity.source_table,
            columns=self.select_columns,
            key_columns=self.key_columns,
            watermark_column=self.window.column if self.window else None,
            source_filter=self.entity.entity.source_filter,
            has_low=bool(self.window and self.window.low is not None),
            after=after,
        )

    def read_batches(self) -> Iterator[list[Record]]:
        """Yield pages of records (source column names plus ``_src_updated_at``)."""
        size = self.extraction.page_size
        params: dict[str, Any] = {"limit": size}
        if self.window is not None:
            params["high"] = self.window.high
            if self.window.low is not None:
                params["low"] = self.window.low
        last: list[Any] | None = None
        wm_col = self.window.column if self.window else None
        cutoff = self.snapshot.cutoff
        with self.snapshot.conn.cursor(row_factory=dict_row) as cur:
            while True:
                if last is not None:
                    params.update({f"k{i}": v for i, v in enumerate(last)})
                cur.execute(self.page_query(after=last is not None), params, prepare=True)
                rows = cur.fetchall()
                if not rows:
                    break
                last = [rows[-1][k] for k in self.key_columns]
                batch: list[Record] = []
                for row in rows:
                    record = {c: row[c] for c in self.mapped}
                    record[SRC_UPDATED_AT] = row[wm_col] if wm_col else cutoff
                    batch.append(record)
                self.stats.pages += 1
                self.stats.rows += len(batch)
                yield batch
                if len(rows) < size:
                    break

    def read(self) -> Iterator[Record]:
        for batch in self.read_batches():
            yield from batch


@register_source("postgres")
def build_postgres_source(
    *,
    snapshot: SourceSnapshot,
    schema: str,
    entity: ResolvedEntity,
    discovery: Discovery | None = None,
    extraction: Extraction | None = None,
    last_watermark: str | None = None,
) -> PostgresSource:
    """Factory entry for ``source.type == "postgres"``."""
    return PostgresSource(
        snapshot=snapshot,
        schema=schema,
        entity=entity,
        discovery=discovery,
        extraction=extraction,
        last_watermark=last_watermark,
    )
