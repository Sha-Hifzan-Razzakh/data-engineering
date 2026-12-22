"""Dubai Land Department task callables for the ``e1_dld_daily`` DAG.

``sense_landing`` reports whether any dataset has a new file (code 2 when none, so the DAG
skips the loads). ``load_dataset`` loads every new file of one dataset as its own audited run
(file -> bronze -> silver), records it in ``ctl.landing_file`` and moves it to the archive;
with ``mode="api"`` it reads the Dubai Pulse API instead (off by default, needs credentials).
``build_gold`` refreshes ``gold.fact_property_transaction``, ``gold.agg_dubai_mortgage_month``
and ``silver.dld_developer``. Every callable returns a de_core return code (0-4).
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, Literal

import httpx
import psycopg

from de_core.config.apply import apply as apply_config
from de_core.config.loader import LoadedConfig
from de_core.config.models import ResolvedEntity
from de_core.db import connect
from de_core.errors import ConfigError, QualityThresholdError, ReturnCode
from de_core.extract.base import BaseSource, Record
from de_core.extract.build import build_http_source
from de_core.extract.fields import renamer
from de_core.extract.file_zip import ZipCsvSource
from de_core.extract.runner import ExtractResult, extract_to_bronze
from de_core.pipeline import build_gold as build_gold_tables
from de_core.pipeline import ensure_entity_tables, ensure_helpers, load_silver
from de_core.pipeline.api_pipeline import SilverCounts, as_datetime, finish_run, log_step, start_run
from e1.p2.common import interval, load_pipeline, target_dsn
from e1.p2.dld_landing import (
    DATASETS,
    DatasetSpec,
    LandingFile,
    archive,
    dataset_spec,
    ensure_registry,
    landing_root,
    pending_files,
    record_file,
)

log = logging.getLogger(__name__)

SOURCE = "dld"
Interval = tuple[date | datetime, date | datetime]


@dataclass(frozen=True)
class FileRun:
    """Outcome of loading one landing file (or one API pull when ``file`` is ``None``)."""

    file: LandingFile | None
    run_id: int
    return_code: ReturnCode
    landed: int
    silver: SilverCounts | None
    archived_to: Path | None = None


def _compose(
    first: Callable[[Record], Record] | None, second: Callable[[Record], Record]
) -> Callable[[Record], Record]:
    if first is None:
        return second
    return lambda record: second(first(record))


def file_source(entity: ResolvedEntity, spec: DatasetSpec, path: Path) -> ZipCsvSource:
    """A CSV source for one landing file: the entity's bulk settings plus the DLD record step."""
    bulk = entity.bulk
    if bulk is None:
        raise ConfigError(f"entity {entity.name!r} has no bulk (landing) settings")
    return ZipCsvSource(
        path=path,
        encoding=bulk.encoding,
        delimiter=bulk.delimiter,
        record_transform=_compose(renamer(bulk.field_map), spec.prepare),
    )


def api_source(
    entity: ResolvedEntity,
    spec: DatasetSpec,
    *,
    window: Interval | None,
    transport: httpx.BaseTransport | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> BaseSource:
    """The Dubai Pulse API source for one entity, with the DLD record step added."""
    if entity.http is None or not entity.http.endpoint:
        raise ConfigError(f"entity {entity.name!r} has no Dubai Pulse endpoint configured")
    auth = entity.http.auth
    if (
        auth is not None
        and auth.kind == "oauth_client_credentials"
        and not (auth.client_id and auth.client_secret)
    ):
        raise ConfigError("set DUBAI_PULSE_CLIENT_ID and DUBAI_PULSE_CLIENT_SECRET for mode=api")
    source = build_http_source(entity.http, interval=window, transport=transport, sleep=sleep)
    source.record_transform = _compose(source.record_transform, spec.prepare)
    return source


def decide(entity: ResolvedEntity, landed: int, silver: SilverCounts) -> ReturnCode:
    """Return code for one load, by the entity's quarantine threshold."""
    if landed == 0:
        return ReturnCode.NO_NEW_DATA
    if silver.quarantined == 0:
        return ReturnCode.SUCCESS
    share = silver.quarantined / max(silver.input_rows, 1)
    if share > entity.quarantine.threshold:
        if entity.quarantine.on_breach == "fail":
            raise QualityThresholdError(
                f"{entity.name}: {silver.quarantined} of {silver.input_rows} rows quarantined"
            )
        if entity.quarantine.on_breach == "return_code_3":
            return ReturnCode.QUALITY_THRESHOLD_BREACHED
    return ReturnCode.SUCCESS_WITH_QUARANTINE


def run_source(
    conn: psycopg.Connection,
    loaded: LoadedConfig,
    entity: ResolvedEntity,
    source: BaseSource,
    *,
    mode: str,
    params: dict[str, Any],
    window: Interval | None = None,
) -> tuple[int, ReturnCode, ExtractResult | None, SilverCounts | None]:
    """One audited run: ``source`` -> bronze -> silver. Errors mark the run failed and re-raise."""
    cfg = loaded.config
    run_id = start_run(conn, cfg.pipeline.id, loaded.config_hash, params)
    step = 0
    try:
        started = datetime.now(UTC)
        step += 1
        extracted = extract_to_bronze(
            conn,
            source,
            run_id=run_id,
            source_name=f"{cfg.pipeline.id}.{mode}",
            entity=entity.name,
            bronze_table=entity.entity.bronze,
            # the bronze key column holds the derived key (natural or hash)
            key_fields={
                k: ("dld_key" if _uses_derived_key(entity, k) else k)
                for k in entity.entity.primary_key
            },
            interval=(as_datetime(window[0]), as_datetime(window[1])) if window else None,
            drift_policy=entity.schema_drift,
            source_ref=getattr(source, "source_ref", None),
        )
        log_step(
            conn,
            run_id,
            step,
            "extract",
            entity.name,
            ReturnCode.SUCCESS if extracted.landed else ReturnCode.NO_NEW_DATA,
            extracted.landed,
            f"{mode}: {params.get('file') or entity.name}",
            started,
        )
        if extracted.landed == 0:
            finish_run(conn, run_id, ReturnCode.NO_NEW_DATA)
            return run_id, ReturnCode.NO_NEW_DATA, extracted, None
        started = datetime.now(UTC)
        step += 1
        silver = load_silver(conn, entity, run_id=run_id, interval=window)
        code = decide(entity, extracted.landed, silver)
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
        return run_id, code, extracted, silver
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
            log.exception("could not record the failed run", extra={"run_id": run_id})
        raise


def _uses_derived_key(entity: ResolvedEntity, key: str) -> bool:
    col = next((c for c in entity.entity.columns if c.target == key), None)
    return col is not None and col.source_columns == ["dld_key"]


def combine(codes: list[ReturnCode]) -> ReturnCode:
    """One code for several loads: 3 beats 1 beats 0; 2 only when nothing loaded."""
    if not codes:
        return ReturnCode.NO_NEW_DATA
    for worst in (
        ReturnCode.QUALITY_THRESHOLD_BREACHED,
        ReturnCode.SUCCESS_WITH_QUARANTINE,
        ReturnCode.SUCCESS,
    ):
        if worst in codes:
            return worst
    return ReturnCode.NO_NEW_DATA


def prepare(conn: psycopg.Connection, loaded: LoadedConfig) -> None:
    """Apply the config to ``ctl``, ensure entity tables and the landing registry.

    Tables are ensured entity by entity rather than through ``ensure_pipeline_tables``, whose
    "tables ensured" log passes ``created`` in ``extra`` (a reserved LogRecord attribute) and
    raises ``KeyError`` once INFO logging is on.
    """
    apply_config(conn, loaded)
    with conn.transaction():
        ensure_helpers(conn)
        for entity in loaded.config.resolved_entities():
            if entity.entity.enabled:
                ensure_entity_tables(conn, entity, payload_bronze=True)
    ensure_registry(conn)


def load_files(
    conn: psycopg.Connection,
    loaded: LoadedConfig,
    dataset: str,
    *,
    root: Path,
    prepared: bool = False,
) -> list[FileRun]:
    """Load every new file of ``dataset`` in name order; archive each one after it loads.

    A file that fails stays in the landing folder (registry status ``failed``) and the error
    is re-raised, so the next run retries it. Files already loaded (by checksum) are archived
    as duplicates without loading.
    """
    spec = dataset_spec(dataset)
    entity = loaded.config.entity(spec.entity)
    if not prepared:
        prepare(conn, loaded)
    new, duplicates = pending_files(conn, root, dataset)
    for dup in duplicates:
        moved = archive(root, dup, duplicate=True)
        log.warning(
            "dld file already loaded; archived as duplicate",
            extra={"dataset": dataset, "file": dup.path.name, "archived": str(moved)},
        )
    runs: list[FileRun] = []
    for f in new:
        params = {
            "entity": entity.name,
            "mode": "file",
            "step": "load",
            "file": f.path.name,
            "sha256": f.sha256,
        }
        try:
            run_id, code, extracted, silver = run_source(
                conn, loaded, entity, file_source(entity, spec, f.path), mode="file", params=params
            )
        except Exception as exc:
            record_file(conn, f, status="failed", error=f"{type(exc).__name__}: {exc}")
            raise
        landed = extracted.landed if extracted else 0
        moved = archive(root, f)
        record_file(
            conn,
            f,
            status="loaded",
            run_id=run_id,
            return_code=int(code),
            rows_landed=landed,
            archived_path=moved,
        )
        runs.append(FileRun(f, run_id, code, landed, silver, moved))
    return runs


# --------------------------------------------------------------------------- task callables


def sense_landing(
    dataset: str | None = None, root: str | None = None, dsn: str | None = None, **_: Any
) -> int:
    """0 when any watched dataset has a file not yet loaded, else 2 (the DAG skips the loads)."""
    folder = landing_root(root)
    datasets = [dataset] if dataset else list(DATASETS)
    with connect(target_dsn(dsn), autocommit=True) as conn:
        ensure_registry(conn)
        waiting = {d: len(pending_files(conn, folder, d)[0]) for d in datasets}
    log.info("dld landing sensed", extra={"pending": waiting})
    return int(ReturnCode.SUCCESS if any(waiting.values()) else ReturnCode.NO_NEW_DATA)


def load_dataset(
    dataset: str,
    mode: Literal["files", "api"] = "files",
    root: str | None = None,
    interval_start: str | date | datetime | None = None,
    interval_end: str | date | datetime | None = None,
    dsn: str | None = None,
    **_: Any,
) -> int:
    """Load one DLD dataset; returns the combined return code of its runs."""
    loaded = load_pipeline(SOURCE)
    spec = dataset_spec(dataset)
    with connect(target_dsn(dsn), autocommit=True) as conn:
        if mode == "api":
            prepare(conn, loaded)
            entity = loaded.config.entity(spec.entity)
            window = interval(interval_start, interval_end)
            api_run = run_source(
                conn,
                loaded,
                entity,
                api_source(entity, spec, window=window),
                mode="api",
                params={"entity": entity.name, "mode": "api", "step": "load"},
                window=window,
            )
            return int(api_run[1])
        runs = load_files(conn, loaded, dataset, root=landing_root(root))
    code = combine([r.return_code for r in runs])
    log.info(
        "dld load finished",
        extra={
            "dataset": dataset,
            "files": len(runs),
            "code": int(code),
            "landed": sum(r.landed for r in runs),
        },
    )
    return int(code)


def build_gold(dsn: str | None = None, **_: Any) -> int:
    """Refresh the DLD gold tables (and silver.dld_developer) from changed silver rows."""
    loaded = load_pipeline(SOURCE)
    with connect(target_dsn(dsn), autocommit=True) as conn:
        run_id, code = build_gold_tables(conn, loaded)
    log.info("dld gold finished", extra={"run": run_id, "code": int(code)})
    return int(code)
