"""Pipeline-level validation (run step 4) and quarantine reprocessing.

``run_validation`` stages each entity's bronze rows of one run, applies its source-layer rules
and records the results under that run. ``reprocess`` re-checks open quarantine rows after a
fix (code change, late reference data, replay clock moved on): rows that now pass are marked
``resolved`` and appended to the entity's source stage for the silver load; rows that still
fail stay ``open``, or become ``discarded`` when asked.

Validating a run again replaces its ``open`` quarantine rows and never brings back rows already
``resolved`` or ``discarded`` (:mod:`de_core.validate.quarantine`). ``reprocess`` supports the
quarantine tables the engine writes; an API pipeline's table (``de_core.pipeline``) is refused
with :class:`~de_core.errors.CommandUsageError` before any run is opened.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import psycopg
from psycopg import sql

from de_core.config import LoadedConfig, ResolvedEntity, apply
from de_core.errors import CommandUsageError, ConfigError, ReturnCode, run_status
from de_core.validate import sql as q
from de_core.validate.engine import (
    ValidationResult,
    add_dq_columns,
    build_source_stage,
    log_result,
    source_stage_name,
    validate_stage,
)
from de_core.validate.models import QualityProfile, load_profile
from de_core.validate.quarantine import clear_open, is_engine_layout, payload_columns
from de_core.validate.registry import RegisteredRule, apply_profile, load_rules

_SEVERITY = {
    ReturnCode.SUCCESS: 0,
    ReturnCode.NO_NEW_DATA: 0,
    ReturnCode.SUCCESS_WITH_QUARANTINE: 1,
    ReturnCode.QUALITY_THRESHOLD_BREACHED: 3,
    ReturnCode.FAILURE: 4,
}


@dataclass
class ValidationRunResult:
    run_id: int
    entities: list[ValidationResult] = field(default_factory=list)

    @property
    def return_code(self) -> ReturnCode:
        codes = [e.return_code for e in self.entities]
        if not codes or all(c is ReturnCode.NO_NEW_DATA for c in codes):
            return ReturnCode.NO_NEW_DATA
        return max(codes, key=lambda c: _SEVERITY[c])

    def entity(self, name: str) -> ValidationResult:
        for e in self.entities:
            if e.entity == name:
                return e
        raise KeyError(name)


@dataclass
class ReprocessResult:
    run_id: int
    entity: str
    checked: int = 0
    resolved: int = 0
    discarded: int = 0
    still_open: int = 0
    return_code: ReturnCode = ReturnCode.NO_NEW_DATA


def profile_path(loaded: LoadedConfig) -> Path | None:
    """``quality:`` from the pipeline file, resolved next to it."""
    rel = loaded.config.quality
    if rel is None:
        return None
    path = Path(rel)
    if not path.is_absolute() and loaded.path is not None:
        path = loaded.path.parent / path
    return path


def register(
    conn: psycopg.Connection[Any], loaded: LoadedConfig, profile: QualityProfile | None = None
) -> list[RegisteredRule]:
    """Apply the config (inline rules) and then the quality profile to ``ctl``."""
    apply(conn, loaded)
    if profile is None:
        path = profile_path(loaded)
        if path is None:
            return []
        profile = load_profile(path)
    return apply_profile(conn, loaded.config.pipeline.id, profile)


def _selected(loaded: LoadedConfig, names: Sequence[str] | None) -> list[ResolvedEntity]:
    entities = [e for e in loaded.config.resolved_entities() if e.entity.enabled]
    if names:
        unknown = sorted(set(names) - {e.name for e in entities})
        if unknown:
            raise ConfigError(f"unknown or disabled entities: {', '.join(unknown)}")
        entities = [e for e in entities if e.name in names]
    return entities


def latest_run(conn: psycopg.Connection[Any], pipeline_id: str) -> int:
    """The newest run that landed bronze and didn't fail (``succeeded``, or ``skipped`` when it
    found no new rows)."""
    row = conn.execute(
        "SELECT max(r.run_id) FROM ctl.run r WHERE r.pipeline_id = %s"
        " AND r.status IN ('succeeded', 'skipped')"
        " AND EXISTS (SELECT 1 FROM ctl.step_log l WHERE l.run_id = r.run_id"
        " AND l.step = 'extract_bronze')",
        (pipeline_id,),
    ).fetchone()
    if row is None or row[0] is None:
        raise ConfigError(f"pipeline {pipeline_id!r} has no succeeded run to validate")
    return int(row[0])


def run_validation(
    loaded: LoadedConfig,
    *,
    dsn: str,
    run_id: int | None = None,
    entities: Sequence[str] | None = None,
    profile: QualityProfile | None = None,
) -> ValidationRunResult:
    """Validate the bronze rows of ``run_id`` (default: latest succeeded run) per entity."""
    pid = loaded.config.pipeline.id
    with psycopg.connect(dsn, autocommit=True, application_name="de_core.validate") as conn:
        register(conn, loaded, profile)
        rid = run_id if run_id is not None else latest_run(conn, pid)
        selected = _selected(loaded, entities)
        out = ValidationRunResult(rid)
        stage_of = {e.name: source_stage_name(e.name) for e in selected}
        # stage every entity first so reference rules can see same-run parents; a repeat
        # validation replaces the run's open quarantine rows instead of adding to them
        with conn.transaction():
            for ent in selected:
                if ent.quarantine_table is not None:
                    clear_open(conn, ent.quarantine_table, rid)
                build_source_stage(conn, ent, rid)
        for ent in selected:
            rules = load_rules(conn, pid, ent.name, layer="source")
            with conn.transaction():
                res = validate_stage(
                    conn,
                    run_id=rid,
                    entity=ent,
                    rules=rules,
                    stage=stage_of[ent.name],
                    stage_of=stage_of,
                )
                log_result(conn, rid, res)
            out.entities.append(res)
    return out


def _open_run(conn: psycopg.Connection[Any], loaded: LoadedConfig, params: dict[str, Any]) -> int:
    row = conn.execute(
        "INSERT INTO ctl.run (pipeline_id, config_hash, params) VALUES (%s, %s, %s)"
        " RETURNING run_id",
        (loaded.config.pipeline.id, loaded.config_hash, json.dumps(params)),
    ).fetchone()
    assert row is not None
    return int(row[0])


def _close_run(conn: psycopg.Connection[Any], run_id: int, code: ReturnCode, rows: int) -> None:
    conn.execute(
        "UPDATE ctl.run SET ended_at = now(), status = %s, return_code = %s, rows_read = %s,"
        " rows_written = %s WHERE run_id = %s",
        (run_status(code), int(code), rows, rows, run_id),
    )


def reprocess(
    loaded: LoadedConfig,
    *,
    dsn: str,
    entity: str,
    rule: str | None = None,
    discard: bool = False,
    profile: QualityProfile | None = None,
) -> ReprocessResult:
    """Re-validate open quarantine rows of ``entity`` (optionally only those caught by ``rule``)."""
    ent = loaded.config.entity(entity)
    if ent.quarantine_table is None:
        raise ConfigError(f"entity {entity!r} has no quarantine table")
    qt = ent.quarantine_table
    with psycopg.connect(dsn, autocommit=True, application_name="de_core.reprocess") as conn:
        if _exists(conn, qt) and not is_engine_layout(conn, qt):
            raise CommandUsageError(
                f"{qt} is an API/file pipeline quarantine table (no quarantine_id or"
                " failed_rules): engine reprocess only re-checks quarantine written by engine"
                " run, validate and silver. For this pipeline, fix the rule in pipeline.yaml or"
                " the source and rerun the interval with `engine pipeline entity <pipeline.yaml>"
                f" {entity} --start ... --end ...`."
            )
        register(conn, loaded, profile)
        run_id = _open_run(conn, loaded, {"mode": "reprocess", "entity": entity, "rule": rule})
        result = ReprocessResult(run_id, entity)
        try:
            with conn.transaction():
                _reprocess(conn, loaded, ent, qt, run_id, rule, discard, result)
        except BaseException:
            _close_run(conn, run_id, ReturnCode.FAILURE, 0)
            raise
        code = ReturnCode.SUCCESS if result.checked else ReturnCode.NO_NEW_DATA
        result.return_code = code
        _close_run(conn, run_id, code, result.checked)
        conn.execute(
            "INSERT INTO ctl.step_log (run_id, step_no, step, entity, status, return_code, rows,"
            " message, ended_at) VALUES (%s, 1, 'reprocess', %s, 'succeeded', %s, %s, %s, now())",
            (
                run_id,
                entity,
                int(code),
                result.resolved,
                json.dumps(
                    {
                        "checked": result.checked,
                        "resolved": result.resolved,
                        "discarded": result.discarded,
                        "still_open": result.still_open,
                        "rule": rule,
                    }
                ),
            ),
        )
    return result


def _rule_id(pipeline_id: str, rule: str) -> list[str]:
    return [rule] if rule.startswith(f"{pipeline_id}.") else [f"{pipeline_id}.{rule}"]


def _reprocess(
    conn: psycopg.Connection[Any],
    loaded: LoadedConfig,
    ent: ResolvedEntity,
    qt: str,
    run_id: int,
    rule: str | None,
    discard: bool,
    result: ReprocessResult,
) -> None:
    pid = loaded.config.pipeline.id
    exists = conn.execute("SELECT to_regclass(%s)", (qt,)).fetchone()
    if exists is None or exists[0] is None:
        return
    work = f"stage.{ent.name}__reprocess"
    wt, qtid = q.table_ident(work), q.table_ident(qt)
    cols = [n for n, _ in payload_columns(conn, qt)]
    where: sql.Composable = sql.SQL("status = 'open'")
    params: list[Any] = []
    if rule is not None:
        ids = _rule_id(pid, rule)
        where = sql.SQL("status = 'open' AND (rule_id = ANY(%s) OR failed_rules && %s)")
        params = [ids, ids]
    conn.execute("CREATE SCHEMA IF NOT EXISTS stage")
    conn.execute(sql.SQL("DROP TABLE IF EXISTS {}").format(wt))
    conn.execute(
        sql.SQL(
            "CREATE UNLOGGED TABLE {wt} AS SELECT quarantine_id AS _q_id, {cols} FROM {qt}"
            " WHERE {where}"
        ).format(wt=wt, cols=q.column_list(cols), qt=qtid, where=where),
        params,
    )
    add_dq_columns(conn, work)
    rules = [
        r
        for r in load_rules(conn, pid, ent.name, layer="source")
        if r.rule.kind not in ("statistical", "unique")
    ]
    stage_of = {e.name: source_stage_name(e.name) for e in loaded.config.resolved_entities()}
    stage_of = {k: v for k, v in stage_of.items() if _exists(conn, v)}
    res = validate_stage(
        conn,
        run_id=run_id,
        entity=ent,
        rules=rules,
        stage=work,
        stage_of=stage_of,
        quarantine=False,
    )
    result.checked = res.rows_in
    if result.checked == 0:
        return
    tagged = sql.SQL("cardinality({}) > 0").format(sql.Identifier(q.RULES_COL))
    # rows that now pass: resolve and hand them to the silver load via the source stage
    src_stage = source_stage_name(ent.name)
    st = q.table_ident(src_stage)
    if not _exists(conn, src_stage):
        conn.execute(
            sql.SQL("CREATE UNLOGGED TABLE {} AS SELECT {} FROM {} WHERE false").format(
                st, q.column_list(cols), wt
            )
        )
        add_dq_columns(conn, src_stage)
    have = {n for n, _ in payload_columns(conn, src_stage)}
    shared = [c for c in cols if c in have]
    conn.execute(
        sql.SQL("INSERT INTO {st} ({cols}) SELECT {cols} FROM {wt} WHERE NOT {tagged}").format(
            st=st, cols=q.column_list(shared), wt=wt, tagged=tagged
        )
    )
    result.resolved = conn.execute(
        sql.SQL(
            "UPDATE {qt} t SET status = 'resolved', resolved_run_id = %s FROM {wt} w"
            " WHERE t.quarantine_id = w._q_id AND NOT {tagged}"
        ).format(
            qt=qtid,
            wt=wt,
            tagged=sql.SQL("cardinality(w.{}) > 0").format(sql.Identifier(q.RULES_COL)),
        ),
        (run_id,),
    ).rowcount
    if discard:
        result.discarded = conn.execute(
            sql.SQL(
                "UPDATE {qt} t SET status = 'discarded', resolved_run_id = %s,"
                " failed_rules = w.{rules} FROM {wt} w WHERE t.quarantine_id = w._q_id AND {tagged}"
            ).format(
                qt=qtid,
                wt=wt,
                rules=sql.Identifier(q.RULES_COL),
                tagged=sql.SQL("cardinality(w.{}) > 0").format(sql.Identifier(q.RULES_COL)),
            ),
            (run_id,),
        ).rowcount
    else:
        result.still_open = conn.execute(
            sql.SQL(
                "UPDATE {qt} t SET failed_rules = w.{rules}, rule_id = w.{rules}[1]"
                " FROM {wt} w WHERE t.quarantine_id = w._q_id AND {tagged}"
            ).format(
                qt=qtid,
                wt=wt,
                rules=sql.Identifier(q.RULES_COL),
                tagged=sql.SQL("cardinality(w.{}) > 0").format(sql.Identifier(q.RULES_COL)),
            )
        ).rowcount
    conn.execute(sql.SQL("DROP TABLE {}").format(wt))


def _exists(conn: psycopg.Connection[Any], name: str) -> bool:
    row = conn.execute("SELECT to_regclass(%s)", (name,)).fetchone()
    return row is not None and row[0] is not None
