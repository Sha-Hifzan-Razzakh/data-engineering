"""``engine run``: one pipeline run, run steps 1-8, around the existing pieces.

1. **Lock and open.** Take the pipeline's advisory lock (``de_core.engine.lock``); if another run
   holds it, record a ``skipped`` run with return code 2 and stop. Otherwise apply the config and
   open one ``ctl.run`` carrying the config hash, or resume the last failed run (below).
2. **Schema drift** against ``contract.yaml``, before anything is extracted (code 4 on a dropped
   or retyped column).
3. **Extract to bronze** from one source snapshot, in one target transaction
   (``de_core.load``). Bronze is committed here: it is the immutable record of what was read.
4. **Validate and 5. MERGE into silver** (``de_core.silver``), then **6. gold** (the gold step the
   epic registered for this pipeline), then **7. the watermark**, all inside ONE transaction on the
   engine's connection. The watermark moves only if every step returned 0, 1 or 2, so a failure
   anywhere in 4-7 rolls back silver, gold and the watermark together, and the next run
   re-reads the same window.
8. **Close** the run with its return code and counts, and record observations
   (``de_core.observe.checks``).

**Resume.** A run that failed after step 3 is resumed by the next ``engine run``: same run id,
its bronze rows, steps 4-8 again, ``params.attempts`` + 1. ``ctl.step_log`` keeps every attempt's
rows in order (failed steps included). A run whose last attempt ended with code 3 because
validation breached (quarantine share or a ``fail`` rule; ``params.breach = 'validation'``) is
not resumed: its bronze batch would breach again, so it stays closed as it is and the next run
extracts afresh (picking up fixed source rows). A run that ended 3 for another reason (gold's
checks, e.g. a missing FX rate) still resumes.

**Status.** ``ctl.run.status`` follows :func:`de_core.errors.run_status`: 0 and 1 are
``succeeded``, 2 ``skipped``, 3 and 4 ``failed``.

**Retries.** Steps 3 and 4-7 are retried on transient errors (connection drops, serialization
failures) with exponential backoff; the counts go to ``params.retries``.

**Backfill** (``backfill_from`` / ``backfill_to``) reads ``(from, to]`` on the watermark column
instead of the stored watermark and never moves the watermark; MERGE makes the overlap safe.

**Rebuild** (``rebuild_layer``): ``gold`` empties the gold facts and rebuilds them from silver;
``silver`` empties the pipeline's silver tables, replays every bronze run in order through
silver (newer change wins), then rebuilds gold. Neither extracts nor moves the watermark.
"""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal

import psycopg
from psycopg import sql

from de_core.config import LoadedConfig, ResolvedEntity, apply
from de_core.engine.lock import try_lock, unlock
from de_core.engine.steps import GoldOutcome, gold_step_for
from de_core.errors import (
    DeCoreError,
    ReturnCode,
    retry,
    run_status,
)
from de_core.errors.retry import RetryPolicy
from de_core.load.extract_run import ExtractRunResult, run_extract
from de_core.observe.checks import Observation, observe_run
from de_core.runtime import run_context
from de_core.silver.drift import check_drift
from de_core.silver.run import SilverRunResult, reference_order, run_silver

log = logging.getLogger(__name__)

RebuildLayer = Literal["gold", "silver"]
FailPoint = Literal["extract", "silver", "gold", "watermark"]

_SEVERITY = {
    ReturnCode.SUCCESS: 0,
    ReturnCode.NO_NEW_DATA: 0,
    ReturnCode.SUCCESS_WITH_QUARANTINE: 1,
    ReturnCode.QUALITY_THRESHOLD_BREACHED: 3,
    ReturnCode.FAILURE: 4,
}
_OK = {ReturnCode.SUCCESS, ReturnCode.SUCCESS_WITH_QUARANTINE, ReturnCode.NO_NEW_DATA}


class InjectedFailure(RuntimeError):
    """Raised at a named step when a test asks the engine to fail there (``fail_at``)."""


@dataclass
class EngineResult:
    run_id: int | None
    return_code: ReturnCode
    mode: str = "incremental"
    resumed: bool = False
    attempt: int = 1
    extract: ExtractRunResult | None = None
    silver: list[SilverRunResult] = field(default_factory=list)
    gold: GoldOutcome | None = None
    watermark_moved: bool = False
    observations: list[Observation] = field(default_factory=list)
    retries: dict[str, int] = field(default_factory=dict)
    message: str = ""
    notice: str = ""  # why the last failed run was not resumed, for the CLI to print

    @property
    def silver_code(self) -> ReturnCode:
        codes = [s.return_code for s in self.silver]
        if not codes:
            return ReturnCode.NO_NEW_DATA
        return max(codes, key=lambda c: _SEVERITY[c])


def combine(codes: Sequence[ReturnCode]) -> ReturnCode:
    """The run's code: the most severe step code; all 'no new data' stays 2."""
    if not codes or all(c is ReturnCode.NO_NEW_DATA for c in codes):
        return ReturnCode.NO_NEW_DATA
    worst = max(codes, key=lambda c: _SEVERITY[c])
    if worst is ReturnCode.NO_NEW_DATA:
        return ReturnCode.SUCCESS
    return worst


# --- ctl helpers ----------------------------------------------------------------------------


def next_step(conn: psycopg.Connection[Any], run_id: int) -> int:
    row = conn.execute(
        "SELECT COALESCE(max(step_no), 0) + 1 FROM ctl.step_log WHERE run_id = %s", (run_id,)
    ).fetchone()
    assert row is not None
    return int(row[0])


def log_step(
    conn: psycopg.Connection[Any],
    run_id: int,
    step: str,
    *,
    code: ReturnCode = ReturnCode.SUCCESS,
    status: str | None = None,
    rows: int | None = None,
    message: str | None = None,
    entity: str | None = None,
) -> None:
    if status is None:
        status = "succeeded" if code in _OK else "failed"
    conn.execute(
        "INSERT INTO ctl.step_log (run_id, step_no, step, entity, status, return_code, rows,"
        " message, ended_at) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, now())",
        (run_id, next_step(conn, run_id), step, entity, status, int(code), rows, message),
    )


def _merge_params(conn: psycopg.Connection[Any], run_id: int, params: dict[str, Any]) -> None:
    conn.execute(
        "UPDATE ctl.run SET params = params || %s::jsonb WHERE run_id = %s",
        (json.dumps(params, default=str), run_id),
    )


def _pipeline_known(conn: psycopg.Connection[Any], pipeline_id: str) -> bool:
    row = conn.execute("SELECT 1 FROM ctl.pipeline WHERE pipeline_id = %s", (pipeline_id,))
    return row.fetchone() is not None


def _open_run(conn: psycopg.Connection[Any], loaded: LoadedConfig, params: dict[str, Any]) -> int:
    row = conn.execute(
        "INSERT INTO ctl.run (pipeline_id, config_hash, params) VALUES (%s, %s, %s)"
        " RETURNING run_id",
        (loaded.config.pipeline.id, loaded.config_hash, json.dumps(params, default=str)),
    ).fetchone()
    assert row is not None
    return int(row[0])


def _record_skipped(conn: psycopg.Connection[Any], loaded: LoadedConfig) -> int | None:
    """A run that found the lock taken: one ``skipped`` row with code 2, if ``ctl`` knows us."""
    if not _pipeline_known(conn, loaded.config.pipeline.id):
        return None
    run_id = _open_run(conn, loaded, {"engine": True, "mode": "skipped"})
    log_step(
        conn,
        run_id,
        "lock",
        code=ReturnCode.NO_NEW_DATA,
        status="skipped",
        message="another run holds the pipeline lock",
    )
    conn.execute(
        "UPDATE ctl.run SET ended_at = now(), status = 'skipped', return_code = 2"
        " WHERE run_id = %s",
        (run_id,),
    )
    return run_id


def _resumable(
    conn: psycopg.Connection[Any], pipeline_id: str
) -> tuple[int, dict[str, Any], int | None] | None:
    """The last engine run of the pipeline, if it failed after landing bronze:
    ``(run_id, params, return_code)``."""
    row = conn.execute(
        "SELECT run_id, status, params, return_code FROM ctl.run WHERE pipeline_id = %s"
        " AND params->>'engine' = 'true' AND params->>'mode' <> 'skipped'"
        " ORDER BY run_id DESC LIMIT 1",
        (pipeline_id,),
    ).fetchone()
    if row is None:
        return None
    run_id, status, params, code = row
    if status == "failed" and params.get("mode") == "incremental" and params.get("extracted"):
        return int(run_id), dict(params), None if code is None else int(code)
    return None


def _breached_in_validation(
    conn: psycopg.Connection[Any], run_id: int, params: dict[str, Any], code: int | None
) -> bool:
    """Did the run's last attempt end with code 3 because validation breached?

    Runs closed by this version say so in ``params.breach``; for older runs, look for a
    ``validate`` or ``silver_merge`` step with code 3 after the attempt's ``lock`` step.
    """
    if code != ReturnCode.QUALITY_THRESHOLD_BREACHED:
        return False
    if "breach" in params:
        return bool(params["breach"] == "validation")
    row = conn.execute(
        "SELECT EXISTS (SELECT 1 FROM ctl.step_log WHERE run_id = %(r)s"
        " AND step IN ('validate', 'silver_merge') AND return_code = 3 AND step_no >"
        " (SELECT COALESCE(max(step_no), 0) FROM ctl.step_log WHERE run_id = %(r)s"
        " AND step = 'lock'))",
        {"r": run_id},
    ).fetchone()
    return bool(row and row[0])


def _close(
    conn: psycopg.Connection[Any],
    run_id: int,
    code: ReturnCode,
    *,
    rows_read: int | None = None,
    rows_written: int | None = None,
) -> None:
    conn.execute(
        "UPDATE ctl.run SET ended_at = now(), status = %s, return_code = %s,"
        " rows_read = COALESCE(%s, rows_read), rows_written = COALESCE(%s, rows_written)"
        " WHERE run_id = %s",
        (run_status(code), int(code), rows_read, rows_written, run_id),
    )


def _write_watermarks(
    conn: psycopg.Connection[Any], pipeline_id: str, run_id: int, windows: dict[str, str | None]
) -> int:
    moved = 0
    for entity, high in windows.items():
        if high is None:
            continue
        conn.execute(
            "INSERT INTO ctl.watermark (pipeline_id, entity, last_value, last_run_id)"
            " VALUES (%s, %s, %s, %s) ON CONFLICT (pipeline_id, entity) DO UPDATE SET"
            " last_value = EXCLUDED.last_value, last_run_id = EXCLUDED.last_run_id,"
            " updated_at = now()",
            (pipeline_id, entity, high, run_id),
        )
        moved += 1
    return moved


def _silver_entities(loaded: LoadedConfig) -> list[ResolvedEntity]:
    return reference_order(
        [e for e in loaded.config.resolved_entities() if e.entity.enabled and e.entity.silver]
    )


def _bronze_runs(conn: psycopg.Connection[Any], entities: Sequence[ResolvedEntity]) -> list[int]:
    """Every run id with rows in any of the entities' bronze tables, oldest first."""
    ids: set[int] = set()
    for ent in entities:
        exists = conn.execute("SELECT to_regclass(%s)", (ent.entity.bronze,)).fetchone()
        if not exists or exists[0] is None:
            continue
        table = sql.SQL(".").join(sql.Identifier(p) for p in ent.entity.bronze.split("."))
        rows = conn.execute(sql.SQL("SELECT DISTINCT _run_id FROM {}").format(table)).fetchall()
        ids.update(int(r[0]) for r in rows)
    return sorted(ids)


def _qualified(name: str) -> sql.Composed:
    return sql.SQL(".").join(sql.Identifier(p) for p in name.split("."))


def _has_column(conn: psycopg.Connection[Any], table: str, column: str) -> bool:
    schema, name = table.split(".")
    row = conn.execute(
        "SELECT 1 FROM information_schema.columns"
        " WHERE table_schema = %s AND table_name = %s AND column_name = %s",
        (schema, name, column),
    ).fetchone()
    return row is not None


def _truncate_silver(
    conn: psycopg.Connection[Any], entities: Sequence[ResolvedEntity]
) -> list[str]:
    """Empty the silver tables, keeping each soft-deleted key (and the run that flagged it) in
    a temp table: delete flags come from key reconciliation, not from bronze, so a rebuild
    carries them over (:func:`_restore_deletes`). Returns the entities with saved keys."""
    saved = []
    for ent in entities:
        assert ent.entity.silver is not None
        exists = conn.execute("SELECT to_regclass(%s)", (ent.entity.silver,)).fetchone()
        if not exists or exists[0] is None:
            continue
        table = _qualified(ent.entity.silver)
        if _has_column(conn, ent.entity.silver, "is_deleted"):
            keys = sql.SQL(", ").join(sql.Identifier(k) for k in ent.entity.primary_key)
            conn.execute(
                sql.SQL(
                    "CREATE TEMP TABLE {tmp} ON COMMIT DROP AS"
                    " SELECT {keys}, _run_id FROM {t} WHERE is_deleted"
                ).format(tmp=sql.Identifier(f"_deleted_{ent.name}"), keys=keys, t=table)
            )
            saved.append(ent.name)
        conn.execute(sql.SQL("TRUNCATE {}").format(table))
    return saved


def _restore_deletes(
    conn: psycopg.Connection[Any], entities: Sequence[ResolvedEntity], saved: Sequence[str]
) -> int:
    flagged = 0
    for ent in entities:
        if ent.name not in saved:
            continue
        assert ent.entity.silver is not None
        on = sql.SQL(" AND ").join(
            sql.SQL("t.{0} = d.{0}").format(sql.Identifier(k)) for k in ent.entity.primary_key
        )
        flagged += conn.execute(
            sql.SQL(
                "UPDATE {t} AS t SET is_deleted = true, _run_id = d._run_id FROM {d} AS d"
                " WHERE {on}"
            ).format(
                t=_qualified(ent.entity.silver), d=sql.Identifier(f"_deleted_{ent.name}"), on=on
            )
        ).rowcount
    return flagged


# --- the run --------------------------------------------------------------------------------


def run_pipeline(
    loaded: LoadedConfig,
    *,
    dsn: str,
    source_dsn: str | None = None,
    backfill_from: datetime | None = None,
    backfill_to: datetime | None = None,
    rebuild_layer: RebuildLayer | None = None,
    resume: bool = True,
    retry_policy: RetryPolicy | None = None,
    sleep: Callable[[float], None] = time.sleep,
    fail_at: FailPoint | None = None,
) -> EngineResult:
    """Run the pipeline once (steps 1-8). Raises after recording the failure in ``ctl``.

    ``fail_at`` makes the named step raise :class:`InjectedFailure` (for tests and drills).
    """
    pid = loaded.config.pipeline.id
    backfill = backfill_from is not None or backfill_to is not None
    if rebuild_layer and backfill:
        raise ValueError("a run is either a rebuild or a backfill, not both")
    mode = "rebuild" if rebuild_layer else "backfill" if backfill else "incremental"
    policy = retry_policy or RetryPolicy(max_attempts=3, base_delay=1.0)
    with psycopg.connect(dsn, autocommit=True, application_name="de_core.lock") as lock_conn:
        if not try_lock(lock_conn, pid):
            run_id = _record_skipped(lock_conn, loaded)
            log.warning("pipeline locked; run skipped", extra={"pipeline_id": pid})
            return EngineResult(run_id, ReturnCode.NO_NEW_DATA, mode="skipped")
        try:
            with psycopg.connect(dsn, autocommit=True, application_name="de_core.engine") as conn:
                return _run_locked(
                    conn,
                    loaded,
                    dsn=dsn,
                    source_dsn=source_dsn,
                    mode=mode,
                    backfill=(backfill_from, backfill_to) if backfill else None,
                    rebuild_layer=rebuild_layer,
                    resume=resume,
                    policy=policy,
                    sleep=sleep,
                    fail_at=fail_at,
                )
        finally:
            unlock(lock_conn, pid)


def _run_locked(
    conn: psycopg.Connection[Any],
    loaded: LoadedConfig,
    *,
    dsn: str,
    source_dsn: str | None,
    mode: str,
    backfill: tuple[datetime | None, datetime | None] | None,
    rebuild_layer: RebuildLayer | None,
    resume: bool,
    policy: RetryPolicy,
    sleep: Callable[[float], None],
    fail_at: FailPoint | None,
) -> EngineResult:
    pid = loaded.config.pipeline.id
    apply(conn, loaded)
    prior = _resumable(conn, pid) if resume and mode == "incremental" else None
    notice = ""
    if prior is not None and _breached_in_validation(conn, *prior):
        notice = (
            f"run {prior[0]} ended with return code 3 because validation breached: not resumed"
            " (its bronze batch would breach again); it stays closed and a new run starts"
        )
        log.warning(notice, extra={"pipeline_id": pid, "run_id": prior[0]})
        prior = None
    if prior is not None:
        run_id, params, _ = prior
        attempt = int(params.get("attempts", 1)) + 1
        conn.execute(
            "UPDATE ctl.run SET status = 'running', ended_at = NULL, return_code = NULL,"
            " config_hash = %s WHERE run_id = %s",
            (loaded.config_hash, run_id),
        )
        _merge_params(conn, run_id, {"attempts": attempt, "resumed_at": datetime.now()})
        windows: dict[str, str | None] = dict(params.get("windows") or {})
        result = EngineResult(run_id, ReturnCode.SUCCESS, mode, resumed=True, attempt=attempt)
        log_step(conn, run_id, "lock", message=f"resumed, attempt {attempt}")
    else:
        params = {
            "engine": True,
            "mode": mode,
            "attempts": 1,
            "rebuild_layer": rebuild_layer,
            "backfill": [None if b is None else b.isoformat() for b in backfill]
            if backfill
            else None,
        }
        run_id = _open_run(conn, loaded, params)
        windows = {}
        result = EngineResult(run_id, ReturnCode.SUCCESS, mode, notice=notice)
        log_step(
            conn, run_id, "lock", message="pipeline lock taken" + (f"; {notice}" if notice else "")
        )

    def on_retry(step: str) -> Callable[[int, BaseException, float], None]:
        def _cb(attempt: int, exc: BaseException, delay: float) -> None:
            result.retries[step] = attempt
            log.warning(
                "transient error, retrying",
                extra={"step": step, "attempt": attempt, "delay": delay, "error": str(exc)},
            )

        return _cb

    current = "drift"
    with run_context(run_id=str(run_id), pipeline_id=pid):
        try:
            codes: list[ReturnCode] = []
            if not result.resumed and mode != "rebuild":
                current = "schema_drift"
                _drift(conn, loaded, run_id, source_dsn)
                current = "extract"
                if fail_at == "extract":
                    raise InjectedFailure("injected failure at extract")
                extract = retry(policy, on_retry=on_retry("extract"), sleep=sleep)(run_extract)(
                    loaded,
                    target_dsn=dsn,
                    source_dsn=source_dsn,
                    run_id=run_id,
                    start_step=next_step(conn, run_id),
                    backfill=backfill,
                )
                result.extract = extract
                codes.append(extract.return_code)
                windows = (
                    {}
                    if backfill
                    else {
                        e.entity: e.window_high.isoformat() if e.window_high else None
                        for e in extract.entities
                    }
                )
                rows_read = sum(e.rows_read for e in extract.entities)
                conn.execute(
                    "UPDATE ctl.run SET rows_read = %s, rows_written = %s WHERE run_id = %s",
                    (rows_read, extract.rows_written, run_id),
                )
                _merge_params(conn, run_id, {"extracted": True, "windows": windows})

            current = "transform"
            retry(policy, on_retry=on_retry("transform"), sleep=sleep)(_transform)(
                conn,
                loaded,
                dsn,
                run_id,
                result,
                rebuild_layer=rebuild_layer,
                move_watermark=mode == "incremental",
                windows=windows,
                fail_at=fail_at,
            )
            codes.append(result.silver_code)
            if result.gold is not None:
                codes.append(result.gold.return_code)
            if result.gold is not None and result.gold.after_commit is not None:
                result.gold.after_commit(conn)

            current = "observe"
            result.observations = observe_run(conn, loaded, run_id)
            breached = [o for o in result.observations if o.breached]
            log_step(
                conn,
                run_id,
                "observe",
                rows=len(result.observations),
                message=f"{len(result.observations)} observations, {len(breached)} breached",
            )
            result.return_code = combine(codes)
            breach = None
            if result.return_code is ReturnCode.QUALITY_THRESHOLD_BREACHED:
                silver_breached = result.silver_code is ReturnCode.QUALITY_THRESHOLD_BREACHED
                breach = "validation" if silver_breached else "gold"
            _merge_params(conn, run_id, {"retries": result.retries, "breach": breach})
            _close(conn, run_id, result.return_code)
        except BaseException as exc:
            code = exc.return_code if isinstance(exc, DeCoreError) else ReturnCode.FAILURE
            if code in _OK:
                code = ReturnCode.FAILURE
            result.return_code = code
            result.message = str(exc)
            log.error("run failed at %s: %s", current, exc)
            try:
                log_step(conn, run_id, f"failed:{current}", code=code, message=str(exc)[:2000])
                _merge_params(
                    conn,
                    run_id,
                    {"failed_step": current, "retries": result.retries, "breach": None},
                )
                _close(conn, run_id, code)
            except Exception:  # pragma: no cover - ctl unreachable: keep the original error
                log.exception("could not record the failed run")
            raise
    log.info(
        "run finished",
        extra={"run_id": run_id, "pipeline_id": pid, "return_code": int(result.return_code)},
    )
    return result


def _drift(
    conn: psycopg.Connection[Any], loaded: LoadedConfig, run_id: int, source_dsn: str | None
) -> None:
    if loaded.config.source.type != "postgres":
        log_step(conn, run_id, "schema_drift", status="skipped", message="not a postgres source")
        return
    selected = _silver_entities(loaded)
    dsn = source_dsn or loaded.config.source.pg_connection
    with psycopg.connect(dsn, autocommit=True, application_name="de_core.drift") as src:
        reports = check_drift(loaded, source=src, target=conn, entities=selected)
    added = sum(len(r.new) for r in reports)
    log_step(
        conn, run_id, "schema_drift", message=f"{len(reports)} entities checked, {added} added"
    )


def _transform(
    conn: psycopg.Connection[Any],
    loaded: LoadedConfig,
    dsn: str,
    run_id: int,
    result: EngineResult,
    *,
    rebuild_layer: RebuildLayer | None,
    move_watermark: bool,
    windows: dict[str, str | None],
    fail_at: FailPoint | None,
) -> None:
    """Steps 4-7 in one transaction: validate, silver MERGE, gold, watermark."""
    pid = loaded.config.pipeline.id
    gold_step = gold_step_for(pid)
    result.silver = []
    result.gold = None
    result.watermark_moved = False
    with conn.transaction():
        if fail_at == "silver":
            raise InjectedFailure("injected failure at silver")
        if rebuild_layer == "silver":
            entities = _silver_entities(loaded)
            runs = _bronze_runs(conn, entities)
            saved = _truncate_silver(conn, entities)
            for rid in runs:
                result.silver.append(
                    run_silver(loaded, dsn=dsn, run_id=rid, conn=conn, check_schema=False)
                )
            deleted = _restore_deletes(conn, entities, saved)
            log_step(
                conn,
                run_id,
                "rebuild_silver",
                rows=sum(e.staged for s in result.silver for e in s.entities),
                message=f"silver rebuilt from {len(runs)} bronze runs {runs};"
                f" {deleted} delete flags carried over",
            )
        elif rebuild_layer is None:
            result.silver.append(
                run_silver(loaded, dsn=dsn, run_id=run_id, conn=conn, check_schema=False)
            )
        silver_code = result.silver_code
        if silver_code is ReturnCode.QUALITY_THRESHOLD_BREACHED:
            log_step(
                conn,
                run_id,
                "gold",
                code=silver_code,
                status="skipped",
                message="silver breached its quality threshold: gold not written",
            )
        elif gold_step is not None:
            if fail_at == "gold":
                raise InjectedFailure("injected failure at gold")
            result.gold = gold_step(
                conn,
                run_id=run_id,
                start_no=next_step(conn, run_id),
                rebuild=rebuild_layer is not None,
            )
        codes = [silver_code] + ([result.gold.return_code] if result.gold else [])
        if move_watermark and all(c in _OK for c in codes):
            if fail_at == "watermark":
                raise InjectedFailure("injected failure at watermark")
            moved = _write_watermarks(conn, pid, run_id, windows)
            result.watermark_moved = moved > 0
            log_step(conn, run_id, "watermark", rows=moved, message=f"{moved} entities advanced")
        elif move_watermark:
            log_step(
                conn,
                run_id,
                "watermark",
                code=max(codes, key=lambda c: _SEVERITY[c]),
                status="skipped",
                message="a step returned 3 or 4: the watermark stays",
            )
