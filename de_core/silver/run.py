"""Bronze to silver (run steps 4 and 5) for every entity of a run, in one transaction.

Per entity, in reference order (parents before children):

1. **Source stage**: the run's bronze rows (``stage.<entity>__src``), checked by the
   source-layer rules of ``quality.yaml`` (PR-07): fixes, dedup, quarantine, warnings.
2. **Transform**: every target column compiled from ``ctl``-applied ``pipeline.yaml`` into one
   ``SELECT`` over the source stage (``stage.<entity>``), plus the silver row hash.
3. **Target rules**: not-null for required columns, references with ``on_missing: quarantine``
   and the inline ``rules:``. A failing row goes to quarantine *as its source row*, so the
   quarantine table keeps one shape and ``engine reprocess`` can re-check it.
4. **Dedup**: one row per key, the newest ``_src_updated_at`` first (``dedup_order``).
5. **MERGE** into silver: newer change wins, unchanged rows are skipped, a returning row clears
   ``is_deleted``.

Counts go to ``ctl.step_log`` (``silver_merge``) and ``ctl.reconciliation`` (``silver`` and
``quarantine`` layers), where ``matches_source`` says that silver + quarantine + duplicates
equal the run's bronze rows. Everything commits together or not at all. The schema-drift check
against ``contract.yaml`` runs first, before any stage is built.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import psycopg
from psycopg import sql

from de_core.config import LoadedConfig, ResolvedEntity
from de_core.errors import ConfigError, ReturnCode
from de_core.metadata import read_columns
from de_core.silver.drift import DriftReport, check_drift
from de_core.sqlgen import build_merge, build_row_hash, build_silver_ddl, qualified, staging_table
from de_core.state.locks import lock_tables
from de_core.transform import (
    CompileContext,
    apply_seed,
    code_map_domains,
    compile_column,
    load_seed,
)
from de_core.validate import sql as q
from de_core.validate.engine import (
    ValidationResult,
    add_dq_columns,
    build_source_stage,
    log_result,
    source_stage_name,
    validate_stage,
)
from de_core.validate.models import QualityProfile, QualityRule, order_terms
from de_core.validate.quarantine import ensure_quarantine, payload_columns, route_to_quarantine
from de_core.validate.registry import RegisteredRule, load_rules
from de_core.validate.run import register

log = logging.getLogger(__name__)

_SEVERITY = {
    ReturnCode.SUCCESS: 0,
    ReturnCode.NO_NEW_DATA: 0,
    ReturnCode.SUCCESS_WITH_QUARANTINE: 1,
    ReturnCode.QUALITY_THRESHOLD_BREACHED: 3,
    ReturnCode.FAILURE: 4,
}
SOURCE_ROW = "_src_row"


@dataclass
class EntitySilver:
    """One entity's bronze -> silver counts."""

    entity: str
    silver_table: str
    bronze_rows: int = 0
    fixed: int = 0
    deduplicated: int = 0
    quarantined_source: int = 0
    quarantined_target: int = 0
    staged: int = 0
    inserted: int = 0
    updated: int = 0
    unchanged: int = 0
    warnings: dict[str, int] = field(default_factory=dict)
    quarantine_share: float = 0.0
    return_code: ReturnCode = ReturnCode.SUCCESS

    @property
    def quarantined(self) -> int:
        return self.quarantined_source + self.quarantined_target

    @property
    def reconciled(self) -> bool:
        """Silver offered + quarantined + duplicates dropped == bronze rows of the run."""
        return self.staged + self.quarantined + self.deduplicated == self.bronze_rows


@dataclass
class SilverRunResult:
    run_id: int
    entities: list[EntitySilver] = field(default_factory=list)
    drift: list[DriftReport] = field(default_factory=list)
    code_map_rows: int = 0

    @property
    def return_code(self) -> ReturnCode:
        codes = [e.return_code for e in self.entities]
        if not codes or all(c is ReturnCode.NO_NEW_DATA for c in codes):
            return ReturnCode.NO_NEW_DATA
        return max(codes, key=lambda c: _SEVERITY[c])

    def entity(self, name: str) -> EntitySilver:
        for e in self.entities:
            if e.entity == name:
                return e
        raise KeyError(name)


# --- planning -------------------------------------------------------------------------------


def _selected(loaded: LoadedConfig, names: Sequence[str] | None) -> list[ResolvedEntity]:
    entities = [
        e for e in loaded.config.resolved_entities() if e.entity.enabled and e.entity.silver
    ]
    if names:
        unknown = sorted(set(names) - {e.name for e in entities})
        if unknown:
            raise ConfigError(f"unknown, disabled or silver-less entities: {', '.join(unknown)}")
        entities = [e for e in entities if e.name in names]
    return entities


def _silver_owner(entities: Sequence[ResolvedEntity]) -> dict[str, str]:
    """silver table -> entity name."""
    return {e.entity.silver: e.name for e in entities if e.entity.silver}


def reference_order(entities: Sequence[ResolvedEntity]) -> list[ResolvedEntity]:
    """Parents before children (by ``references``), config order otherwise; cycles rejected."""
    owner = _silver_owner(entities)
    deps: dict[str, set[str]] = {}
    for e in entities:
        refs = set()
        for col in e.entity.columns:
            if col.references:
                parent = owner.get(".".join(col.references.split(".")[:2]))
                if parent and parent != e.name:
                    refs.add(parent)
        deps[e.name] = refs
    ordered: list[ResolvedEntity] = []
    done: set[str] = set()
    pending = list(entities)
    while pending:
        ready = [e for e in pending if deps[e.name] <= done]
        if not ready:
            raise ConfigError(
                "entities reference each other in a cycle: " + ", ".join(e.name for e in pending)
            )
        for e in ready:
            ordered.append(e)
            done.add(e.name)
        pending = [e for e in pending if e.name not in done]
    return ordered


def target_rules(
    pipeline_id: str, entity: ResolvedEntity, owners: dict[str, str]
) -> list[RegisteredRule]:
    """Implicit target rules: required columns not null, quarantining references."""
    out: list[RegisteredRule] = []
    pk = set(entity.entity.primary_key)
    for col in entity.entity.columns:
        base = f"{pipeline_id}.{entity.name}.{col.target}"
        if col.target in pk or not col.nullable:
            out.append(
                RegisteredRule(
                    f"{base}.required",
                    QualityRule(
                        id=f"REQ_{col.target}",
                        entity=entity.name,
                        kind="null",
                        column=col.target,
                        layer="target",
                        reason="MISSING_REQUIRED_VALUE",
                        description=f"{col.target} is required in silver",
                    ),
                )
            )
        if col.references and col.on_missing == "quarantine":
            parent = owners.get(".".join(col.references.split(".")[:2]))
            out.append(
                RegisteredRule(
                    f"{base}.reference",
                    QualityRule(
                        id=f"REF_{col.target}",
                        entity=entity.name,
                        kind="reference",
                        column=col.target,
                        references=col.references,
                        also_stage_of=parent,
                        allow_null=col.nullable,
                        layer="target",
                        reason="ORPHAN_REFERENCE",
                        description=f"{col.target} exists in {col.references}",
                    ),
                )
            )
    return out


# --- SQL steps -------------------------------------------------------------------------------


def _scalar(conn: psycopg.Connection[Any], stmt: sql.SQL | sql.Composed, params: Any = None) -> Any:
    row = conn.execute(stmt, params).fetchone()
    return None if row is None else row[0]


def _exists(conn: psycopg.Connection[Any], table: str) -> bool:
    return _scalar(conn, sql.SQL("SELECT to_regclass(%s)"), (table,)) is not None


def target_stage_name(entity: ResolvedEntity) -> str:
    """The stage the MERGE reads (``stage.<entity>``, as ``build_merge`` expects)."""
    return f"stage.{entity.name}"


def build_target_select(
    entity: ResolvedEntity, source_stage: str, stage_columns: Sequence[str], run_id: int
) -> sql.Composed:
    """``SELECT`` producing every target column, the audit columns and the silver row hash."""
    ctx = CompileContext(stage_columns=frozenset(stage_columns))
    exprs = [
        sql.SQL("{} AS {}").format(compile_column(col, ctx), sql.Identifier(col.target))
        for col in entity.entity.columns
    ]
    have = set(stage_columns)
    updated = (
        sql.SQL("COALESCE(s._src_updated_at, s._ingested_at)")
        if "_ingested_at" in have
        else sql.SQL("COALESCE(s._src_updated_at, now())")
    )
    ref = sql.SQL("s._source_ref") if "_source_ref" in have else sql.Literal(source_stage)
    audit = [
        sql.SQL("{} AS _src_updated_at").format(updated),
        sql.SQL("{}::bigint AS _run_id").format(sql.Literal(run_id)),
        sql.SQL("{} AS _source_ref").format(ref),
        sql.SQL("s.{} AS {}").format(sql.Identifier(q.ROW_ID), sql.Identifier(SOURCE_ROW)),
    ]
    inner = sql.SQL("SELECT {} FROM {} s").format(
        sql.SQL(",\n       ").join([*exprs, *audit]), q.table_ident(source_stage)
    )
    return sql.SQL("SELECT x.*, {}::char(64) AS _row_hash FROM ({}) x").format(
        build_row_hash(entity.hash_columns, alias="x"), inner
    )


def _build_target_stage(
    conn: psycopg.Connection[Any], entity: ResolvedEntity, source_stage: str, run_id: int
) -> str:
    name = target_stage_name(entity)
    t = q.table_ident(name)
    cols = [n for n, _ in payload_columns(conn, source_stage)] + [q.ROW_ID]
    conn.execute(sql.SQL("DROP TABLE IF EXISTS {}").format(t))
    conn.execute(
        sql.SQL("CREATE UNLOGGED TABLE {} AS {}").format(
            t, build_target_select(entity, source_stage, cols, run_id)
        )
    )
    add_dq_columns(conn, name)
    return name


def _route_target_failures(
    conn: psycopg.Connection[Any],
    *,
    entity: ResolvedEntity,
    source_stage: str,
    target: str,
    run_id: int,
    reasons: dict[str, str],
) -> int:
    """Quarantine the source rows behind failing target rows; drop them from the target."""
    rules_col, tagged = sql.Identifier(q.RULES_COL), sql.SQL("cardinality(t.{}) > 0")
    n = conn.execute(
        sql.SQL(
            "UPDATE {src} s SET {rules} = t.{rules} FROM {tgt} t"
            " WHERE s.{row} = t.{srow} AND {tagged}"
        ).format(
            src=q.table_ident(source_stage),
            tgt=q.table_ident(target),
            rules=rules_col,
            row=sql.Identifier(q.ROW_ID),
            srow=sql.Identifier(SOURCE_ROW),
            tagged=tagged.format(rules_col),
        )
    ).rowcount
    if not n:
        return 0
    assert entity.quarantine_table is not None
    ensure_quarantine(conn, entity.quarantine_table, source_stage)
    moved = route_to_quarantine(
        conn,
        stage=source_stage,
        quarantine_table=entity.quarantine_table,
        run_id=run_id,
        reasons=reasons,
    )
    conn.execute(
        sql.SQL("DELETE FROM {} t WHERE {}").format(q.table_ident(target), tagged.format(rules_col))
    )
    return moved


def _dedup(conn: psycopg.Connection[Any], entity: ResolvedEntity, target: str) -> int:
    """Keep one row per key: ``dedup_order`` (default newest ``_src_updated_at``) then row id."""
    order_spec = entity.entity.dedup_order or ["_src_updated_at desc"]
    order: list[sql.Composable] = [
        sql.SQL("{} {} NULLS LAST").format(sql.Identifier(c), sql.SQL("DESC" if desc else "ASC"))
        for c, desc in order_terms(order_spec)
    ]
    order.append(sql.Identifier(q.ROW_ID))
    row = sql.Identifier(q.ROW_ID)
    return conn.execute(
        sql.SQL(
            "DELETE FROM {t} t USING (SELECT {row}, row_number() OVER (PARTITION BY {keys}"
            " ORDER BY {order}) AS rn FROM {t}) d WHERE t.{row} = d.{row} AND d.rn > 1"
        ).format(
            t=q.table_ident(target),
            row=row,
            keys=sql.SQL(", ").join(sql.Identifier(k) for k in entity.entity.primary_key),
            order=sql.SQL(", ").join(order),
        )
    ).rowcount


def ensure_silver(conn: psycopg.Connection[Any], entity: ResolvedEntity) -> None:
    """Create the silver table, or add mapped columns it lacks (additive only, nullable)."""
    assert entity.entity.silver is not None
    schema, table = entity.entity.silver.split(".")
    conn.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(schema)))
    existing = {c.name for c in read_columns(conn, schema, table)}
    if not existing:
        conn.execute(build_silver_ddl(entity))
        return
    for col in entity.entity.columns:
        if col.target not in existing and col.type is not None:
            log.warning(
                "silver column added", extra={"table": entity.entity.silver, "column": col.target}
            )
            conn.execute(
                sql.SQL("ALTER TABLE {} ADD COLUMN {} {}").format(
                    qualified(entity.entity.silver), sql.Identifier(col.target), sql.SQL(col.type)
                )
            )


def _merge(conn: psycopg.Connection[Any], entity: ResolvedEntity, target: str) -> tuple[int, int]:
    """MERGE the target stage into silver; returns (inserted, inserted + updated)."""
    assert entity.entity.silver is not None
    if target != staging_table(entity).as_string(None).replace('"', ""):
        raise ConfigError(f"target stage {target} is not where the MERGE reads")
    on = sql.SQL(" AND ").join(
        sql.SQL("t.{0} = s.{0}").format(sql.Identifier(k)) for k in entity.entity.primary_key
    )
    inserted = int(
        _scalar(
            conn,
            sql.SQL(
                "SELECT count(*) FROM {} s WHERE NOT EXISTS (SELECT 1 FROM {} t WHERE {})"
            ).format(q.table_ident(target), qualified(entity.entity.silver), on),
        )
    )
    changed = conn.execute(build_merge(entity)).rowcount
    return inserted, changed


def _reconcile(conn: psycopg.Connection[Any], run_id: int, res: EntitySilver) -> None:
    for layer, count in (("silver", res.staged), ("quarantine", res.quarantined)):
        conn.execute(
            "INSERT INTO ctl.reconciliation (run_id, entity, layer, row_count, matches_source)"
            " VALUES (%s, %s, %s, %s, %s) ON CONFLICT (run_id, entity, layer) DO UPDATE SET"
            " row_count = EXCLUDED.row_count, matches_source = EXCLUDED.matches_source,"
            " checked_at = now()",
            (run_id, res.entity, layer, count, res.reconciled),
        )


def _next_step(conn: psycopg.Connection[Any], run_id: int) -> int:
    return int(
        _scalar(
            conn,
            sql.SQL("SELECT COALESCE(max(step_no), 0) + 1 FROM ctl.step_log WHERE run_id = %s"),
            (run_id,),
        )
    )


def _log_entity(conn: psycopg.Connection[Any], run_id: int, res: EntitySilver) -> None:
    summary = {
        "bronze_rows": res.bronze_rows,
        "fixed": res.fixed,
        "deduplicated": res.deduplicated,
        "quarantined_source": res.quarantined_source,
        "quarantined_target": res.quarantined_target,
        "staged": res.staged,
        "inserted": res.inserted,
        "updated": res.updated,
        "unchanged": res.unchanged,
        "warnings": res.warnings,
        "quarantine_share": round(res.quarantine_share, 6),
        "reconciled": res.reconciled,
    }
    status = "failed" if res.return_code is ReturnCode.QUALITY_THRESHOLD_BREACHED else "succeeded"
    conn.execute(
        "INSERT INTO ctl.step_log (run_id, step_no, step, entity, status, return_code, rows,"
        " message, ended_at) VALUES (%s, %s, 'silver_merge', %s, %s, %s, %s, %s, now())",
        (
            run_id,
            _next_step(conn, run_id),
            res.entity,
            status,
            int(res.return_code),
            res.inserted + res.updated,
            json.dumps(summary),
        ),
    )


# --- run ---------------------------------------------------------------------------------------


def latest_bronze_run(conn: psycopg.Connection[Any], pipeline_id: str) -> int:
    """The newest succeeded run that landed bronze."""
    row = conn.execute(
        "SELECT max(r.run_id) FROM ctl.run r WHERE r.pipeline_id = %s AND r.status = 'succeeded'"
        " AND EXISTS (SELECT 1 FROM ctl.step_log l WHERE l.run_id = r.run_id"
        " AND l.step = 'extract_bronze')",
        (pipeline_id,),
    ).fetchone()
    if row is None or row[0] is None:
        raise ConfigError(f"pipeline {pipeline_id!r} has no succeeded bronze run")
    return int(row[0])


def code_map_path(loaded: LoadedConfig) -> Path | None:
    """``code_map.yaml`` next to ``pipeline.yaml``, if present."""
    if loaded.path is None:
        return None
    path = loaded.path.parent / "code_map.yaml"
    return path if path.exists() else None


def apply_code_map(conn: psycopg.Connection[Any], loaded: LoadedConfig) -> int:
    """Load the pipeline's code map seed and check it covers every domain the columns use."""
    path = code_map_path(loaded)
    used: set[str] = set()
    for e in loaded.config.entities:
        used |= code_map_domains(list(e.columns))
    if path is None:
        if used:
            raise ConfigError(f"columns use code_map domains {sorted(used)} but no code_map.yaml")
        return 0
    seed = load_seed(path)
    missing = sorted(used - set(seed))
    if missing:
        raise ConfigError(f"code_map.yaml lacks domains used by columns: {', '.join(missing)}")
    return apply_seed(conn, seed)


def _check_drift(
    loaded: LoadedConfig,
    conn: psycopg.Connection[Any],
    selected: list[ResolvedEntity],
    source_dsn: str | None,
) -> list[DriftReport]:
    if loaded.config.source.type != "postgres":
        return []
    dsn = source_dsn or loaded.config.source.pg_connection
    with psycopg.connect(dsn, autocommit=True, application_name="de_core.drift") as src:
        return check_drift(loaded, source=src, target=conn, entities=selected)


def run_silver(
    loaded: LoadedConfig,
    *,
    dsn: str,
    run_id: int | None = None,
    entities: Sequence[str] | None = None,
    source_dsn: str | None = None,
    check_schema: bool = True,
    from_stage: bool = False,
    profile: QualityProfile | None = None,
    conn: psycopg.Connection[Any] | None = None,
) -> SilverRunResult:
    """Load the bronze rows of ``run_id`` (default: the latest bronze run) into silver.

    ``from_stage`` skips rebuilding and re-validating the source stages and uses them as they
    are (for example after ``engine reprocess`` appended resolved rows).

    The engine (``engine run``) passes its own open ``conn``: the load then runs as a savepoint
    inside the engine's transaction, so the MERGE commits together with gold and the
    watermark, or not at all.
    """
    if conn is not None:
        return _run_silver(
            conn, loaded, run_id, entities, source_dsn, check_schema, from_stage, profile
        )
    with psycopg.connect(dsn, autocommit=True, application_name="de_core.silver") as own:
        return _run_silver(
            own, loaded, run_id, entities, source_dsn, check_schema, from_stage, profile
        )


def _run_silver(
    conn: psycopg.Connection[Any],
    loaded: LoadedConfig,
    run_id: int | None,
    entities: Sequence[str] | None,
    source_dsn: str | None,
    check_schema: bool,
    from_stage: bool,
    profile: QualityProfile | None,
) -> SilverRunResult:
    pid = loaded.config.pipeline.id
    selected = reference_order(_selected(loaded, entities))
    with conn.transaction():
        # Parallel intervals upsert the same ctl rule rows: serialise the registration too.
        lock_tables(conn, ["ctl.quality_rule"])
        register(conn, loaded, profile)
    rid = run_id if run_id is not None else latest_bronze_run(conn, pid)
    out = SilverRunResult(rid)
    if check_schema:
        try:
            out.drift = _check_drift(loaded, conn, selected, source_dsn)
        except Exception as exc:
            conn.execute(
                "INSERT INTO ctl.step_log (run_id, step_no, step, status, return_code,"
                " message, ended_at) VALUES (%s, %s, 'schema_drift', 'failed', 4, %s, now())",
                (rid, _next_step(conn, rid), str(exc)),
            )
            raise
    with conn.transaction():
        # Parallel backfill intervals share stage.<entity> and the silver tables: hold every
        # target's MERGE lock until this transaction ends (de_core.state.locks).
        lock_tables(conn, [e.entity.silver or "" for e in selected])
        out.code_map_rows = apply_code_map(conn, loaded)
        owners = _silver_owner(loaded.config.resolved_entities())
        source_stage = {e.name: source_stage_name(e.name) for e in selected}
        validated: dict[str, ValidationResult | None] = {}
        if from_stage:
            missing = [s for s in source_stage.values() if not _exists(conn, s)]
            if missing:
                raise ConfigError(f"--from-stage but stages are missing: {', '.join(missing)}")
            validated = {e.name: None for e in selected}
        else:
            for ent in selected:  # every stage first: reference rules see same-run parents
                _clear_run_quarantine(conn, ent, rid)
                build_source_stage(conn, ent, rid)
            for ent in selected:
                res = validate_stage(
                    conn,
                    run_id=rid,
                    entity=ent,
                    rules=load_rules(conn, pid, ent.name, layer="source"),
                    stage=source_stage[ent.name],
                    stage_of=source_stage,
                )
                log_result(conn, rid, res)
                validated[ent.name] = res
        target_stage: dict[str, str] = {}
        for ent in selected:
            res_e = _load_entity(
                conn,
                loaded,
                ent,
                rid,
                source_stage[ent.name],
                validated[ent.name],
                owners,
                target_stage,
            )
            out.entities.append(res_e)
    log.info(
        "silver finished",
        extra={"pipeline_id": pid, "run_id": rid, "return_code": int(out.return_code)},
    )
    return out


def _clear_run_quarantine(conn: psycopg.Connection[Any], ent: ResolvedEntity, run_id: int) -> None:
    """A rerun of the same run re-validates: drop its still-open quarantine rows first."""
    qt = ent.quarantine_table
    if qt is not None and _exists(conn, qt):
        conn.execute(
            sql.SQL("DELETE FROM {} WHERE run_id = %s AND status = 'open'").format(
                q.table_ident(qt)
            ),
            (run_id,),
        )


def _load_entity(
    conn: psycopg.Connection[Any],
    loaded: LoadedConfig,
    ent: ResolvedEntity,
    run_id: int,
    source_stage: str,
    validated: ValidationResult | None,
    owners: dict[str, str],
    target_stage: dict[str, str],
) -> EntitySilver:
    pid = loaded.config.pipeline.id
    assert ent.entity.silver is not None
    res = EntitySilver(ent.name, ent.entity.silver)
    if validated is not None:
        res.bronze_rows = validated.rows_in
        res.fixed = validated.rows_fixed
        res.deduplicated = validated.rows_deduplicated
        res.quarantined_source = validated.rows_quarantined
        res.warnings = {
            r.rule_id.rsplit(".", 1)[-1]: r.rows
            for r in validated.rules
            if r.action == "warn" and r.rows
        }
    else:
        res.bronze_rows = int(
            _scalar(conn, sql.SQL("SELECT count(*) FROM {}").format(q.table_ident(source_stage)))
        )
    ensure_silver(conn, ent)
    target = _build_target_stage(conn, ent, source_stage, run_id)
    target_stage[ent.name] = target

    rules = target_rules(pid, ent, owners) + load_rules(conn, pid, ent.name, layer="target")
    checked = validate_stage(
        conn,
        run_id=run_id,
        entity=ent,
        rules=rules,
        stage=target,
        stage_of=dict(target_stage),
        quarantine=False,
    )
    for r in checked.rules:
        if r.action == "warn" and r.rows:
            res.warnings[r.rule_id.rsplit(".", 1)[-1]] = r.rows
    reasons = {reg.rule_id: reg.rule.reason_code for reg in rules}
    res.quarantined_target = _route_target_failures(
        conn, entity=ent, source_stage=source_stage, target=target, run_id=run_id, reasons=reasons
    )
    res.deduplicated += _dedup(conn, ent, target)
    res.staged = int(
        _scalar(conn, sql.SQL("SELECT count(*) FROM {}").format(q.table_ident(target)))
    )
    if res.staged:
        res.inserted, changed = _merge(conn, ent, target)
        res.updated = changed - res.inserted
        res.unchanged = res.staged - changed
    base = res.bronze_rows - (validated.rows_deduplicated if validated else 0)
    res.quarantine_share = res.quarantined / base if base else 0.0
    breached = (
        res.quarantine_share > ent.quarantine.threshold and ent.quarantine.on_breach != "warn"
    )
    src_code = validated.return_code if validated is not None else ReturnCode.SUCCESS
    target_failed = checked.return_code is ReturnCode.QUALITY_THRESHOLD_BREACHED  # a fail rule
    if breached or target_failed or src_code is ReturnCode.QUALITY_THRESHOLD_BREACHED:
        res.return_code = ReturnCode.QUALITY_THRESHOLD_BREACHED
    elif res.quarantined:
        res.return_code = ReturnCode.SUCCESS_WITH_QUARANTINE
    elif res.bronze_rows == 0:
        res.return_code = ReturnCode.NO_NEW_DATA
    else:
        res.return_code = ReturnCode.SUCCESS
    if res.quarantined_target:
        conn.execute(
            "UPDATE ctl.run SET rows_quarantined = rows_quarantined + %s WHERE run_id = %s",
            (res.quarantined_target, run_id),
        )
    _reconcile(conn, run_id, res)
    _log_entity(conn, run_id, res)
    return res
