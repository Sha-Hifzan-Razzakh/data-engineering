"""Run one entity of an API or file pipeline: source -> bronze -> silver, with run audit.

One call is one ``ctl.run``:

1. **extract**: build the source from config (``api`` reads ``http`` settings, ``bulk`` reads
   the ``bulk`` file), land every record in bronze (payload layout) with the extract log,
   drift snapshot and reconciliation rows (:func:`de_core.extract.extract_to_bronze`).
2. **silver**: project this run's bronze rows into typed columns (payload transforms), check
   them (not-null keys and required columns, column rules, entity checks), quarantine
   failures with the rule and reason, drop duplicate keys keeping the newest, stage the rest
   and MERGE into silver (newer change wins, unchanged rows skipped).

Return codes: 0 success, 1 success with quarantined rows, 2 no new data, 3 quarantine share
above the entity's threshold (silver still loaded; callers skip gold), 4 failure (raised).
Gold is built separately by :func:`build_gold`, from silver rows changed since the last gold
run.
"""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from datetime import time as dtime
from pathlib import Path
from typing import Any, Literal

import httpx
import psycopg
from psycopg import sql

from de_core.config.apply import apply as apply_config
from de_core.config.loader import LoadedConfig
from de_core.config.models import ResolvedEntity
from de_core.config.rules import expand_rule
from de_core.errors import ConfigError, QualityThresholdError, ReturnCode, run_status
from de_core.extract.base import BaseSource
from de_core.extract.build import build_bulk_source, build_http_source
from de_core.extract.runner import ExtractResult, extract_to_bronze
from de_core.pipeline.sqlfiles import find_repo_root, resolve_path, run_sql_file
from de_core.pipeline.tables import ensure_pipeline_tables
from de_core.pipeline.transforms import column_expression
from de_core.sqlgen.builders import build_merge, build_row_hash, qualified, staging_table
from de_core.state.locks import lock_tables

logger = logging.getLogger(__name__)

Mode = Literal["api", "bulk"]
Interval = tuple[date | datetime, date | datetime]


@dataclass(frozen=True)
class SilverCounts:
    """What one silver load did."""

    input_rows: int
    quarantined: int
    duplicates: int
    staged: int
    merged: int
    warnings: dict[str, int] = field(default_factory=dict)


@dataclass(frozen=True)
class RunResult:
    """Outcome of :func:`run_entity`."""

    run_id: int
    return_code: ReturnCode
    landed: int
    silver: SilverCounts | None
    extract: ExtractResult | None

    @property
    def quarantined(self) -> int:
        return self.silver.quarantined if self.silver else 0

    @property
    def merged(self) -> int:
        return self.silver.merged if self.silver else 0


# --------------------------------------------------------------------------- run audit


def start_run(
    conn: psycopg.Connection, pipeline_id: str, config_hash: str, params: Mapping[str, Any]
) -> int:
    """Insert a ``running`` row into ``ctl.run`` and return its id."""
    with conn.transaction():
        row = conn.execute(
            "INSERT INTO ctl.run (pipeline_id, config_hash, params) VALUES (%s, %s, %s) "
            "RETURNING run_id",
            (pipeline_id, config_hash, json.dumps(params, default=str)),
        ).fetchone()
    assert row is not None
    return int(row[0])


def finish_run(
    conn: psycopg.Connection,
    run_id: int,
    code: ReturnCode,
    *,
    rows_read: int = 0,
    rows_written: int = 0,
    rows_quarantined: int = 0,
    params: Mapping[str, Any] | None = None,
) -> None:
    """Close the run with its return code and counts; the status is
    :func:`de_core.errors.run_status` (0 and 1 succeeded, 2 skipped, 3 and 4 failed)."""
    status = run_status(code)
    with conn.transaction():
        conn.execute(
            "UPDATE ctl.run SET ended_at = now(), status = %s, return_code = %s, rows_read = %s, "
            "rows_written = %s, rows_quarantined = %s, params = params || %s::jsonb "
            "WHERE run_id = %s",
            (
                status,
                int(code),
                rows_read,
                rows_written,
                rows_quarantined,
                json.dumps(dict(params or {}), default=str),
                run_id,
            ),
        )


def log_step(
    conn: psycopg.Connection,
    run_id: int,
    step_no: int,
    step: str,
    entity: str | None,
    code: ReturnCode,
    rows: int | None,
    message: str | None = None,
    started_at: datetime | None = None,
) -> None:
    """One ``ctl.step_log`` row."""
    status = "failed" if code == ReturnCode.FAILURE else "succeeded"
    with conn.transaction():
        conn.execute(
            "INSERT INTO ctl.step_log (run_id, step_no, step, entity, status, return_code, rows, "
            "message, started_at, ended_at) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, "
            "COALESCE(%s, now()), now())",
            (run_id, step_no, step, entity, status, int(code), rows, message, started_at),
        )


def _reconcile(
    conn: psycopg.Connection, run_id: int, entity: str, layer: str, rows: int, matches: bool | None
) -> None:
    conn.execute(
        "INSERT INTO ctl.reconciliation (run_id, entity, layer, row_count, matches_source) "
        "VALUES (%s, %s, %s, %s, %s) ON CONFLICT (run_id, entity, layer) DO UPDATE "
        "SET row_count = EXCLUDED.row_count, matches_source = EXCLUDED.matches_source, "
        "checked_at = now()",
        (run_id, entity, layer, rows, matches),
    )


# --------------------------------------------------------------------------- helpers


def as_datetime(value: date | datetime) -> datetime:
    """Dates become midnight UTC; naive datetimes are taken as UTC."""
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    return datetime.combine(value, dtime.min, tzinfo=UTC)


def _interval_sql(interval: Interval | None, which: int) -> sql.Composable:
    if interval is None:
        return sql.SQL("CURRENT_DATE" if which else "'-infinity'::timestamptz")
    return sql.Literal(as_datetime(interval[which]))


def _expression(text: str, interval: Interval | None) -> sql.Composable:
    """A configured SQL check with ``{interval_start}``/``{interval_end}`` bound as literals."""
    parts: list[sql.Composable] = []
    rest = text
    while True:
        cut = [(rest.find(tok), tok) for tok in ("{interval_start}", "{interval_end}")]
        cut = [(i, tok) for i, tok in cut if i >= 0]
        if not cut:
            parts.append(sql.SQL(rest))
            break
        i, tok = min(cut)
        parts.append(sql.SQL(rest[:i]))
        parts.append(_interval_sql(interval, 0 if tok == "{interval_start}" else 1))
        rest = rest[i + len(tok) :]
    return sql.Composed(parts)


def _dedup_order(entity: ResolvedEntity) -> sql.Composable:
    allowed = {*entity.target_columns, "_src_updated_at"}
    items: list[sql.Composable] = []
    for spec in entity.entity.dedup_order or ["_src_updated_at desc"]:
        name, _, direction = spec.strip().partition(" ")
        direction = direction.strip().upper() or "ASC"
        if name not in allowed or direction not in {"ASC", "DESC"}:
            raise ConfigError(f"{entity.name}: bad dedup_order entry {spec!r}")
        items.append(sql.SQL("{} {} NULLS LAST").format(sql.Identifier(name), sql.SQL(direction)))
    return sql.SQL(", ").join(items)


@dataclass(frozen=True)
class _Rule:
    rule_id: str
    reason: str
    expression: sql.Composable


def row_rules(entity: ResolvedEntity, interval: Interval | None) -> tuple[list[_Rule], list[_Rule]]:
    """Quarantine rules and warn-only rules for one entity, in evaluation order."""
    e = entity.entity
    pk = set(e.primary_key)
    quarantine: list[_Rule] = []
    warn: list[_Rule] = []
    for col in e.columns:
        if col.target in pk or not col.nullable:
            quarantine.append(
                _Rule(
                    f"{e.name}.{col.target}.not_null",
                    f"{col.target} is missing or not a valid {col.type}",
                    sql.SQL("{} IS NOT NULL").format(sql.Identifier(col.target)),
                )
            )
    for col in e.columns:
        for rule in col.rules:
            row = expand_rule(entity.pipeline_id, e.name, col.target, rule)
            if row.kind == "unique":
                continue  # enforced by key dedup
            quarantine.append(
                _Rule(row.rule_id, f"{col.target} fails {rule}", sql.SQL(row.expression))
            )
    for check in e.checks:
        check_rule = _Rule(check.id, check.reason, _expression(check.expression, interval))
        (quarantine if check.action == "quarantine" else warn).append(check_rule)
    return quarantine, warn


def _case(rules: list[_Rule], field_name: str) -> sql.Composable:
    if not rules:
        return sql.SQL("NULL::text")
    branches = sql.SQL(" ").join(
        sql.SQL("WHEN NOT COALESCE(({}), false) THEN {}").format(
            r.expression, sql.Literal(r.rule_id if field_name == "rule_id" else r.reason)
        )
        for r in rules
    )
    return sql.SQL("CASE {} END").format(branches)


# --------------------------------------------------------------------------- silver


def load_silver(
    conn: psycopg.Connection,
    entity: ResolvedEntity,
    *,
    run_id: int,
    interval: Interval | None = None,
) -> SilverCounts:
    """Bronze rows of ``run_id`` -> checks -> quarantine / staging -> MERGE into silver."""
    e = entity.entity
    if e.silver is None or entity.quarantine_table is None:
        raise ConfigError(f"entity {e.name!r} has no silver table")
    cols = [c.target for c in e.columns]
    col_ids = sql.SQL(", ").join(sql.Identifier(c) for c in cols)
    pk_ids = sql.SQL(", ").join(sql.Identifier(k) for k in e.primary_key)
    exprs = sql.SQL(",\n  ").join(
        sql.SQL("{} AS {}").format(column_expression(c, "b"), sql.Identifier(c.target))
        for c in e.columns
    )
    quarantine_rules, warn_rules = row_rules(entity, interval)

    with conn.transaction():
        # Parallel backfill intervals share the stage table and the silver table: hold the
        # silver table's MERGE lock until this transaction ends (de_core.state.locks).
        lock_tables(conn, [e.silver])
        conn.execute(
            sql.SQL(
                "CREATE TEMP TABLE _e1_typed ON COMMIT DROP AS\nSELECT\n  {exprs},\n"
                "  b._ingested_at AS _src_updated_at, b._run_id AS _run_id,\n"
                "  b._source_ref AS _source_ref, b.payload AS _payload\n"
                "FROM {bronze} AS b WHERE b._run_id = {run_id}"
            ).format(exprs=exprs, bronze=qualified(e.bronze), run_id=sql.Literal(run_id))
        )
        conn.execute(
            sql.SQL(
                "CREATE TEMP TABLE _e1_checked ON COMMIT DROP AS\n"
                "SELECT t.*, {rid} AS _rule_id, {reason} AS _reason FROM _e1_typed AS t"
            ).format(
                rid=_case(quarantine_rules, "rule_id"), reason=_case(quarantine_rules, "reason")
            )
        )
        row = conn.execute(
            "SELECT count(*), count(*) FILTER (WHERE _rule_id IS NOT NULL) FROM _e1_checked"
        ).fetchone()
        assert row is not None
        input_rows, quarantined = int(row[0]), int(row[1])

        conn.execute(
            sql.SQL(
                "INSERT INTO {q} ({cols}, rule_id, reason, _run_id, _source_ref, payload)\n"
                "SELECT {cols}, _rule_id, _reason, _run_id, _source_ref, _payload\n"
                "FROM _e1_checked WHERE _rule_id IS NOT NULL"
            ).format(q=qualified(entity.quarantine_table), cols=col_ids)
        )

        warnings: dict[str, int] = {}
        for rule in warn_rules:
            hit = conn.execute(
                sql.SQL(
                    "SELECT count(*) FROM _e1_checked WHERE _rule_id IS NULL "
                    "AND NOT COALESCE(({}), false)"
                ).format(rule.expression)
            ).fetchone()
            if hit and int(hit[0]):
                warnings[rule.rule_id] = int(hit[0])
                logger.warning(
                    "check failed (warn only)",
                    extra={"entity": e.name, "rule": rule.rule_id, "rows": int(hit[0])},
                )

        conn.execute(sql.SQL("TRUNCATE {}").format(staging_table(entity)))
        cur = conn.execute(
            sql.SQL(
                "INSERT INTO {stage} ({cols}, _row_hash, _src_updated_at, _run_id, _source_ref)\n"
                "SELECT DISTINCT ON ({pk}) {cols}, {hash}, _src_updated_at, _run_id, _source_ref\n"
                "FROM _e1_checked WHERE _rule_id IS NULL ORDER BY {pk}, {order}"
            ).format(
                stage=staging_table(entity),
                cols=col_ids,
                pk=pk_ids,
                hash=build_row_hash(entity.hash_columns or cols),
                order=_dedup_order(entity),
            )
        )
        staged = max(cur.rowcount, 0)
        merged = max(conn.execute(build_merge(entity)).rowcount, 0)
        duplicates = input_rows - quarantined - staged
        _reconcile(
            conn, run_id, e.name, "silver", staged, input_rows == staged + quarantined + duplicates
        )
        _reconcile(conn, run_id, e.name, "quarantine", quarantined, None)
    return SilverCounts(input_rows, quarantined, duplicates, staged, merged, warnings)


# --------------------------------------------------------------------------- runner


def _decide(entity: ResolvedEntity, landed: int, silver: SilverCounts) -> ReturnCode:
    if landed == 0:
        return ReturnCode.NO_NEW_DATA
    if silver.quarantined == 0:
        return ReturnCode.SUCCESS
    share = silver.quarantined / max(silver.input_rows, 1)
    if share > entity.quarantine.threshold:
        if entity.quarantine.on_breach == "fail":
            raise QualityThresholdError(
                f"{entity.name}: {silver.quarantined} of {silver.input_rows} rows quarantined"
                f" ({share:.1%} > {entity.quarantine.threshold:.1%})"
            )
        if entity.quarantine.on_breach == "return_code_3":
            return ReturnCode.QUALITY_THRESHOLD_BREACHED
    return ReturnCode.SUCCESS_WITH_QUARANTINE


def build_source(
    entity: ResolvedEntity,
    mode: Mode,
    *,
    interval: Interval | None = None,
    transport: httpx.BaseTransport | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> BaseSource:
    """The configured source for ``mode`` (``api`` -> http settings, ``bulk`` -> bulk file)."""
    if mode == "api":
        if entity.http is None:
            raise ConfigError(f"entity {entity.name!r} has no http settings")
        return build_http_source(entity.http, interval=interval, transport=transport, sleep=sleep)
    if entity.bulk is None:
        raise ConfigError(f"entity {entity.name!r} has no bulk file settings")
    return build_bulk_source(entity.bulk, transport=transport)


def run_entity(
    conn: psycopg.Connection,
    loaded: LoadedConfig,
    entity_name: str,
    *,
    mode: Mode = "api",
    interval: Interval | None = None,
    transport: httpx.BaseTransport | None = None,
    sleep: Callable[[float], None] = time.sleep,
    prepare: bool = True,
    allow_bulk_reload: bool = False,
) -> RunResult:
    """Extract one entity into bronze and load it into silver as one audited run.

    ``prepare`` applies the config to the ``ctl`` metadata tables and ensures the entity's
    tables first (both idempotent). Errors mark the run failed and are re-raised.

    A bulk file is a snapshot that can be older than what the API has already loaded, and
    its rows count as newer when loaded, so ``mode="bulk"`` into a silver table that already
    has rows needs ``allow_bulk_reload=True``.
    """
    cfg = loaded.config
    entity = cfg.entity(entity_name)
    if prepare:
        apply_config(conn, loaded)
        ensure_pipeline_tables(conn, cfg)
    if mode == "bulk" and not allow_bulk_reload and entity.entity.silver:
        row = conn.execute(
            sql.SQL("SELECT EXISTS (SELECT 1 FROM {})").format(qualified(entity.entity.silver))
        ).fetchone()
        if row and row[0]:
            raise ConfigError(
                f"{entity.entity.silver} already has rows: a bulk reload could revert newer API "
                "changes; pass allow_bulk_reload=True (--allow-bulk-reload) to load it anyway"
            )
    params: dict[str, Any] = {"entity": entity.name, "mode": mode, "step": "load"}
    if interval is not None:
        params["interval_start"] = as_datetime(interval[0]).isoformat()
        params["interval_end"] = as_datetime(interval[1]).isoformat()
    run_id = start_run(conn, cfg.pipeline.id, loaded.config_hash, params)
    step = 0
    try:
        source = build_source(entity, mode, interval=interval, transport=transport, sleep=sleep)
        started = datetime.now(UTC)
        step += 1
        extracted = extract_to_bronze(
            conn,
            source,
            run_id=run_id,
            # bulk files and the API have different shapes: one drift snapshot per mode
            source_name=f"{cfg.pipeline.id}.{mode}",
            entity=entity.name,
            bronze_table=entity.entity.bronze,
            key_fields={k: k for k in entity.entity.primary_key},
            interval=(as_datetime(interval[0]), as_datetime(interval[1])) if interval else None,
            drift_policy=entity.schema_drift,
        )
        log_step(
            conn,
            run_id,
            step,
            "extract",
            entity.name,
            ReturnCode.SUCCESS if extracted.landed else ReturnCode.NO_NEW_DATA,
            extracted.landed,
            f"{mode}: {extracted.stats.http_calls} http calls",
            started,
        )
        if extracted.landed == 0:
            finish_run(conn, run_id, ReturnCode.NO_NEW_DATA)
            return RunResult(run_id, ReturnCode.NO_NEW_DATA, 0, None, extracted)

        started = datetime.now(UTC)
        step += 1
        silver = load_silver(conn, entity, run_id=run_id, interval=interval)
        code = _decide(entity, extracted.landed, silver)
        log_step(
            conn,
            run_id,
            step,
            "silver",
            entity.name,
            code,
            silver.merged,
            f"staged {silver.staged}, quarantined {silver.quarantined}, "
            f"duplicates {silver.duplicates}",
            started,
        )
        finish_run(
            conn,
            run_id,
            code,
            rows_read=extracted.landed,
            rows_written=silver.merged,
            rows_quarantined=silver.quarantined,
        )
        return RunResult(run_id, code, extracted.landed, silver, extracted)
    except BaseException as exc:
        try:
            log_step(
                conn,
                run_id,
                step + 1,
                "error",
                entity.name,
                ReturnCode.FAILURE,
                None,
                f"{type(exc).__name__}: {exc}"[:2000],
            )
            finish_run(conn, run_id, ReturnCode.FAILURE)
        except psycopg.Error:  # pragma: no cover - audit must not hide the real error
            logger.exception("could not record the failed run", extra={"run_id": run_id})
        raise


# --------------------------------------------------------------------------- gold


def _require_applied(conn: psycopg.Connection, loaded: LoadedConfig) -> None:
    """Gold needs the pipeline in ``ctl.pipeline`` (``ctl.run`` refers to it) and its silver
    tables; say which command to run first instead of failing on a foreign key."""
    cfg = loaded.config
    where = str(loaded.path) if loaded.path else "<pipeline.yaml>"
    registered = _table_exists(conn, "ctl.pipeline") and (
        conn.execute(
            "SELECT 1 FROM ctl.pipeline WHERE pipeline_id = %s", (cfg.pipeline.id,)
        ).fetchone()
        is not None
    )
    if not registered:
        raise ConfigError(
            f"pipeline {cfg.pipeline.id!r} is not registered in ctl.pipeline: run"
            f" `engine config apply {where}` (or `engine pipeline entity`) first"
        )
    missing = [e.silver for e in cfg.entities if e.silver and not _table_exists(conn, e.silver)]
    if missing:
        raise ConfigError(
            f"silver tables missing: {', '.join(str(m) for m in missing)}: run"
            f" `engine pipeline entity {where} <entity>` (or `engine tables ensure {where}`) first"
        )


def _table_exists(conn: psycopg.Connection, name: str) -> bool:
    row = conn.execute("SELECT to_regclass(%s)", (name,)).fetchone()
    return row is not None and row[0] is not None


def _last_gold_mark(conn: psycopg.Connection, pipeline_id: str) -> int:
    row = conn.execute(
        "SELECT COALESCE(max((params ->> 'silver_max_run_id')::bigint), 0) FROM ctl.run "
        "WHERE pipeline_id = %s AND status = 'succeeded' AND params ->> 'step' = 'gold'",
        (pipeline_id,),
    ).fetchone()
    return int(row[0]) if row else 0


def ensure_gold(conn: psycopg.Connection, loaded: LoadedConfig, base: Path | None = None) -> None:
    """Run each gold table's ``ddl`` file (idempotent ``CREATE ... IF NOT EXISTS``)."""
    root = base or find_repo_root(loaded.path.parent if loaded.path else None)
    with conn.transaction():
        for gold in loaded.config.gold:
            if gold.ddl:
                run_sql_file(conn, resolve_path(gold.ddl, root))


def build_gold(
    conn: psycopg.Connection, loaded: LoadedConfig, *, base: Path | None = None
) -> tuple[int, ReturnCode]:
    """Refresh every gold table that has a ``build`` file from silver rows changed since the
    last gold run, in one transaction. Returns ``(run_id, return code)``.

    Build files receive ``%(since_run_id)s`` (exclusive) and ``%(run_id)s``.
    """
    cfg = loaded.config
    _require_applied(conn, loaded)
    root = base or find_repo_root(loaded.path.parent if loaded.path else None)
    ensure_gold(conn, loaded, root)
    since = _last_gold_mark(conn, cfg.pipeline.id)
    silver_tables = [e.silver for e in cfg.entities if e.silver]
    run_id = start_run(conn, cfg.pipeline.id, loaded.config_hash, {"step": "gold"})
    try:
        newest = since
        for table in silver_tables:
            assert table is not None
            row = conn.execute(
                sql.SQL("SELECT COALESCE(max(_run_id), 0) FROM {}").format(qualified(table))
            ).fetchone()
            newest = max(newest, int(row[0]) if row else 0)
        if newest <= since:
            finish_run(conn, run_id, ReturnCode.NO_NEW_DATA, params={"silver_max_run_id": since})
            return run_id, ReturnCode.NO_NEW_DATA
        written = 0
        with conn.transaction():
            lock_tables(conn, [g.table for g in cfg.gold if g.build])
            for step_no, gold in enumerate((g for g in cfg.gold if g.build), start=1):
                assert gold.build is not None
                started = datetime.now(UTC)
                rows = run_sql_file(
                    conn,
                    resolve_path(gold.build, root),
                    {"since_run_id": since, "run_id": run_id},
                )
                written += rows
                conn.execute(
                    "INSERT INTO ctl.step_log (run_id, step_no, step, entity, status, "
                    "return_code, rows, started_at, ended_at) "
                    "VALUES (%s, %s, 'gold', %s, 'succeeded', 0, %s, %s, now())",
                    (run_id, step_no, gold.table, rows, started),
                )
        finish_run(
            conn,
            run_id,
            ReturnCode.SUCCESS,
            rows_written=written,
            params={"silver_max_run_id": newest},
        )
        return run_id, ReturnCode.SUCCESS
    except BaseException:
        finish_run(conn, run_id, ReturnCode.FAILURE)
        raise
