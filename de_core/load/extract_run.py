"""Run steps 1-3 for a relational source: open the run, extract every entity, land bronze.

All entities are read from one source snapshot and written to bronze in one target transaction,
so a run lands completely or not at all. Each entity gets a ``ctl.step_log`` row and two
``ctl.reconciliation`` rows (``src`` rows read, ``bronze`` rows appended). The watermark only
moves when asked (``advance_watermark``): in a full run, PR-11 moves it together with silver.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

import psycopg

from de_core.config import LoadedConfig, apply
from de_core.config.models import ResolvedEntity
from de_core.errors import ConfigError, ReturnCode
from de_core.extract.base import create_source
from de_core.extract.postgres import PostgresSource, SourceSnapshot, WatermarkWindow
from de_core.load.bronze import append_batch, ensure_bronze
from de_core.metadata import ColumnInfo, discover_tables

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class EntityExtract:
    """One entity's result."""

    entity: str
    bronze_table: str
    rows_read: int
    rows_written: int
    pages: int
    window_low: datetime | None
    window_high: datetime | None
    new_columns: tuple[str, ...] = ()


@dataclass
class ExtractRunResult:
    """What a run extracted."""

    run_id: int
    cutoff: datetime
    snapshot_id: str
    return_code: ReturnCode
    entities: list[EntityExtract] = field(default_factory=list)

    @property
    def rows_written(self) -> int:
        return sum(e.rows_written for e in self.entities)


def _last_watermark(conn: psycopg.Connection[Any], pipeline_id: str, entity: str) -> str | None:
    row = conn.execute(
        "SELECT last_value FROM ctl.watermark WHERE pipeline_id = %s AND entity = %s",
        (pipeline_id, entity),
    ).fetchone()
    return None if row is None else row[0]


def _open_run(conn: psycopg.Connection[Any], loaded: LoadedConfig, params: dict[str, Any]) -> int:
    with conn.transaction():
        row = conn.execute(
            "INSERT INTO ctl.run (pipeline_id, config_hash, params) VALUES (%s, %s, %s)"
            " RETURNING run_id",
            (loaded.config.pipeline.id, loaded.config_hash, json.dumps(params)),
        ).fetchone()
    assert row is not None
    return int(row[0])


def _close_run(
    conn: psycopg.Connection[Any],
    run_id: int,
    code: ReturnCode,
    *,
    rows_read: int = 0,
    rows_written: int = 0,
) -> None:
    status = "succeeded" if code in (ReturnCode.SUCCESS, ReturnCode.NO_NEW_DATA) else "failed"
    with conn.transaction():
        conn.execute(
            "UPDATE ctl.run SET ended_at = now(), status = %s, return_code = %s,"
            " rows_read = %s, rows_written = %s WHERE run_id = %s",
            (status, int(code), rows_read, rows_written, run_id),
        )


def _selected(loaded: LoadedConfig, names: Sequence[str] | None) -> list[ResolvedEntity]:
    entities = [e for e in loaded.config.resolved_entities() if e.entity.enabled]
    if names:
        known = {e.name for e in entities}
        unknown = [n for n in names if n not in known]
        if unknown:
            raise ConfigError(f"unknown or disabled entities: {', '.join(unknown)}")
        entities = [e for e in entities if e.name in names]
    return entities


def _bronze_columns(source: PostgresSource) -> list[ColumnInfo]:
    """The projected source columns, typed as in the source, in projection order."""
    types = source.source_types
    return [ColumnInfo(c, types[c], True, i) for i, c in enumerate(source.mapped, start=1)]


def run_extract(
    loaded: LoadedConfig,
    *,
    target_dsn: str,
    source_dsn: str | None = None,
    entities: Sequence[str] | None = None,
    advance_watermark: bool = False,
    app_role: str | None = None,
    run_id: int | None = None,
    start_step: int = 1,
    backfill: tuple[datetime | None, datetime | None] | None = None,
) -> ExtractRunResult:
    """Extract the selected entities into bronze; returns per-entity counts and the run id.

    Standalone, this opens and closes its own ``ctl.run``. The engine (``de_core.engine``)
    passes its own ``run_id`` instead: then the run is neither opened nor closed here, step
    numbers start at ``start_step``, and ``backfill`` (``(from, to]``, either end optional)
    replaces the watermark window for a backfill.
    """
    cfg = loaded.config
    if cfg.source.type != "postgres":
        raise ConfigError(f"run_extract reads postgres sources, not {cfg.source.type!r}")
    selected = _selected(loaded, entities)
    if advance_watermark and backfill is not None:
        raise ConfigError("a backfill window never advances the watermark")
    with psycopg.connect(target_dsn, autocommit=True, application_name="de_core.load") as tgt:
        if run_id is not None:
            return _extract(
                loaded,
                tgt,
                run_id,
                selected,
                source_dsn,
                advance_watermark,
                app_role,
                start_step=start_step,
                backfill=backfill,
            )
        params = {"mode": "extract", "entities": [e.name for e in selected]}
        apply(tgt, loaded)
        run_id = _open_run(tgt, loaded, params)
        try:
            result = _extract(
                loaded, tgt, run_id, selected, source_dsn, advance_watermark, app_role
            )
        except BaseException:
            _close_run(tgt, run_id, ReturnCode.FAILURE)
            raise
        rows_read = sum(e.rows_read for e in result.entities)
        _close_run(
            tgt, run_id, result.return_code, rows_read=rows_read, rows_written=result.rows_written
        )
    return result


def _extract(
    loaded: LoadedConfig,
    tgt: psycopg.Connection[Any],
    run_id: int,
    selected: list[ResolvedEntity],
    source_dsn: str | None,
    advance_watermark: bool,
    app_role: str | None,
    *,
    start_step: int = 1,
    backfill: tuple[datetime | None, datetime | None] | None = None,
) -> ExtractRunResult:
    cfg = loaded.config
    pid = cfg.pipeline.id
    with SourceSnapshot(
        source_dsn or cfg.source.pg_connection, isolation=cfg.source.extraction.isolation
    ) as snap:
        assert snap.cutoff is not None and snap.snapshot_id is not None
        discovered = set(discover_tables(snap.conn, cfg.source.pg_schema, cfg.source.discovery))
        missing = [
            e.entity.source_table for e in selected if e.entity.source_table not in discovered
        ]
        if missing:
            raise ConfigError(
                f"entities point at tables excluded by discovery or absent: {', '.join(missing)}"
            )
        result = ExtractRunResult(run_id, snap.cutoff, snap.snapshot_id, ReturnCode.NO_NEW_DATA)
        with tgt.transaction():  # every entity lands, or none does
            for step_no, ent in enumerate(selected, start=start_step):
                result.entities.append(
                    _extract_entity(
                        loaded,
                        tgt,
                        snap,
                        run_id,
                        step_no,
                        ent,
                        advance_watermark,
                        app_role,
                        backfill=backfill,
                    )
                )
        if result.rows_written:
            result.return_code = ReturnCode.SUCCESS
        log.info(
            "extract finished",
            extra={"pipeline_id": pid, "run_id": run_id, "rows": result.rows_written},
        )
        return result


def _extract_entity(
    loaded: LoadedConfig,
    tgt: psycopg.Connection[Any],
    snap: SourceSnapshot,
    run_id: int,
    step_no: int,
    ent: ResolvedEntity,
    advance_watermark: bool,
    app_role: str | None,
    *,
    backfill: tuple[datetime | None, datetime | None] | None = None,
) -> EntityExtract:
    cfg = loaded.config
    pid = cfg.pipeline.id
    source = create_source(
        "postgres",
        snapshot=snap,
        schema=cfg.source.schema_name,
        entity=ent,
        discovery=cfg.source.discovery,
        extraction=cfg.source.extraction,
        last_watermark=_last_watermark(tgt, pid, ent.name),
    )
    assert isinstance(source, PostgresSource)
    if backfill is not None and source.window is not None:  # ignore the stored watermark
        assert snap.cutoff is not None
        from_ts, to_ts = backfill
        to_dt = snap.cutoff if to_ts is None else min(to_ts, snap.cutoff)
        source.window = WatermarkWindow(source.window.column, from_ts, to_dt)
    if source.stats.new_columns:
        log.warning(
            "unmapped new source columns",
            extra={"entity": ent.name, "columns": source.stats.new_columns},
        )
    bronze = ensure_bronze(tgt, ent.entity.bronze, _bronze_columns(source), app_role=app_role)
    window = source.window
    assert snap.cutoff is not None
    high = window.high if window else snap.cutoff
    low = window.low.isoformat() if window and window.low else "-inf"
    ref = f"{cfg.source.schema_name}.{ent.entity.source_table}[{low},{high.isoformat()}]"
    written = 0
    for batch in source.read_batches():
        written += append_batch(tgt, bronze, batch, run_id=run_id, source_ref=ref)
    read = source.stats.rows
    tgt.execute(
        "INSERT INTO ctl.step_log (run_id, step_no, step, entity, status, return_code, rows,"
        " message, ended_at) VALUES (%s, %s, 'extract_bronze', %s, 'succeeded', %s, %s, %s,"
        " now())",
        (run_id, step_no, ent.name, 0 if written else 2, written, ref),
    )
    for layer, count in (("src", read), ("bronze", written)):
        tgt.execute(
            "INSERT INTO ctl.reconciliation (run_id, entity, layer, row_count, matches_source)"
            " VALUES (%s, %s, %s, %s, %s)",
            (run_id, ent.name, layer, count, count == read),
        )
    if advance_watermark and window is not None:
        tgt.execute(
            """
            INSERT INTO ctl.watermark (pipeline_id, entity, last_value, last_run_id)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (pipeline_id, entity) DO UPDATE SET
                last_value = EXCLUDED.last_value, last_run_id = EXCLUDED.last_run_id,
                updated_at = now()
            """,
            (pid, ent.name, window.high.isoformat(), run_id),
        )
    return EntityExtract(
        entity=ent.name,
        bronze_table=bronze.table,
        rows_read=read,
        rows_written=written,
        pages=source.stats.pages,
        window_low=window.low if window else None,
        window_high=window.high if window else None,
        new_columns=tuple(source.stats.new_columns),
    )
