"""Run a set of rules over one entity's staged batch (run step 4).

Order inside one transaction:

1. ``fix`` rules correct rows in place (and raise flag columns).
2. ``unique`` rules with ``fix`` drop duplicates, keeping the first by ``keep_order``.
3. Every row rule is evaluated set-based: ``quarantine`` rules tag failing rows in
   ``_dq_rules``, ``warn`` and ``fail`` rules are counted.
4. Tagged rows move to the quarantine table with the first rule's id and reason.
5. ``statistical`` rules run on what is left; ``quarantine_share`` is the share of the batch
   quarantined in step 4 (R01). Its threshold falls back to ``defaults.quarantine`` when the
   profile has no such rule.

Every rule's count lands in ``ctl.step_log``; ``ctl.run.rows_quarantined`` is recomputed from
the quarantine tables.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Sequence
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

import psycopg
from psycopg import sql

from de_core.config import ResolvedEntity
from de_core.errors import ConfigError, QualityThresholdError, ReturnCode
from de_core.validate import sql as q
from de_core.validate.models import QualityRule
from de_core.validate.quarantine import (
    ensure_quarantine,
    refresh_rows_quarantined,
    route_to_quarantine,
)
from de_core.validate.registry import RegisteredRule

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class RuleResult:
    rule_id: str
    action: str
    rows: int
    status: str = "succeeded"  # skipped when the rule could not run (e.g. missing table)
    value: float | None = None
    breached: bool = False
    message: str = ""


@dataclass
class ValidationResult:
    entity: str
    stage: str
    rows_in: int = 0
    rows_fixed: int = 0
    rows_deduplicated: int = 0
    rows_quarantined: int = 0
    rows_out: int = 0
    quarantine_share: float = 0.0
    threshold: float | None = None
    rules: list[RuleResult] = field(default_factory=list)
    return_code: ReturnCode = ReturnCode.SUCCESS

    def by_rule(self) -> dict[str, RuleResult]:
        return {r.rule_id: r for r in self.rules}

    def raise_on_breach(self) -> None:
        if self.return_code is ReturnCode.QUALITY_THRESHOLD_BREACHED:
            raise QualityThresholdError(
                f"{self.entity}: quarantined {self.rows_quarantined} of {self.rows_in} rows"
                f" ({self.quarantine_share:.2%}) or a fail rule broke"
            )


def source_stage_name(entity: str) -> str:
    """The stage table that holds an entity's source-layer batch."""
    return f"stage.{entity}__src"


def _missing_table(conn: psycopg.Connection[Any], qualified: str) -> bool:
    row = conn.execute("SELECT to_regclass(%s)", (qualified,)).fetchone()
    return row is None or row[0] is None


def build_source_stage(
    conn: psycopg.Connection[Any], entity: ResolvedEntity, run_id: int, *, stage: str | None = None
) -> tuple[str, int]:
    """(Re)create the entity's source stage from bronze rows of ``run_id``; returns (name, rows)."""
    name = stage or source_stage_name(entity.name)
    bronze = q.table_ident(entity.entity.bronze)
    t = q.table_ident(name)
    conn.execute("CREATE SCHEMA IF NOT EXISTS stage")
    conn.execute(sql.SQL("DROP TABLE IF EXISTS {}").format(t))
    conn.execute(
        sql.SQL("CREATE UNLOGGED TABLE {} AS SELECT * FROM {} WHERE _run_id = %s").format(
            t, bronze
        ),
        (run_id,),
    )
    add_dq_columns(conn, name)
    row = conn.execute(sql.SQL("SELECT count(*) FROM {}").format(t)).fetchone()
    assert row is not None
    return name, int(row[0])


def add_dq_columns(conn: psycopg.Connection[Any], stage: str) -> None:
    conn.execute(
        sql.SQL(
            "ALTER TABLE {} ADD COLUMN IF NOT EXISTS {} bigint GENERATED ALWAYS AS IDENTITY,"
            " ADD COLUMN IF NOT EXISTS {} text[] NOT NULL DEFAULT '{{}}'"
        ).format(q.table_ident(stage), sql.Identifier(q.ROW_ID), sql.Identifier(q.RULES_COL))
    )


def _scalar(conn: psycopg.Connection[Any], stmt: sql.Composed | sql.SQL) -> Any:
    row = conn.execute(stmt).fetchone()
    return None if row is None else row[0]


def _referenced_table(rule: QualityRule) -> str | None:
    if rule.kind == "reference" and rule.check is None and rule.references:
        return ".".join(rule.references.split(".")[:2])
    return None


def validate_stage(
    conn: psycopg.Connection[Any],
    *,
    run_id: int,
    entity: ResolvedEntity,
    rules: Sequence[RegisteredRule],
    stage: str,
    stage_of: dict[str, str] | None = None,
    quarantine: bool = True,
) -> ValidationResult:
    """Apply ``rules`` to ``stage`` (already holding the batch, with ``_dq_*`` columns)."""
    result = ValidationResult(entity=entity.name, stage=stage)
    t = q.table_ident(stage)
    result.rows_in = int(_scalar(conn, sql.SQL("SELECT count(*) FROM {}").format(t)))
    if result.rows_in == 0:
        result.return_code = ReturnCode.NO_NEW_DATA
        return result
    stage_of = dict(stage_of or {})
    stage_of.setdefault(entity.name, stage)

    fixes = [r for r in rules if r.rule.action == "fix" and r.rule.kind != "unique"]
    dedups = [r for r in rules if r.rule.action == "fix" and r.rule.kind == "unique"]
    row_rules = [r for r in rules if r.rule.action != "fix" and r.rule.kind != "statistical"]
    stats = [r for r in rules if r.rule.kind == "statistical"]
    fail_broken = False

    # Index before any fix: an index built after this transaction's own (HOT) updates is
    # flagged indcheckxmin and the planner can't use it until the transaction ends.
    indexed = False
    for reg in [*fixes, *row_rules]:
        idx = q.stage_index(reg.rule, stage)
        if idx is not None:
            conn.execute(idx)
            indexed = True
    if indexed:
        conn.execute(sql.SQL("ANALYZE {}").format(t))

    for reg in fixes:
        r = reg.rule
        if r.flag_column:
            conn.execute(
                sql.SQL(
                    "ALTER TABLE {} ADD COLUMN IF NOT EXISTS {} boolean NOT NULL DEFAULT false"
                ).format(t, sql.Identifier(r.flag_column))
            )
        n = conn.execute(q.apply_fix(r, stage, stage_of=stage_of)).rowcount
        result.rows_fixed += n
        if n and r.severity == "warn":
            log.warning(
                "rule %s: fixed %d rows of %s (%s)", reg.rule_id, n, entity.name, r.reason_code
            )
        result.rules.append(RuleResult(reg.rule_id, "fix", n, message=r.reason_code))

    for reg in dedups:
        n = conn.execute(q.delete_ids(q.duplicate_ids(reg.rule, stage), stage)).rowcount
        result.rows_deduplicated += n
        result.rules.append(RuleResult(reg.rule_id, "fix", n, message="duplicates dropped"))

    reasons: dict[str, str] = {}
    for reg in row_rules:
        r = reg.rule
        ref = _referenced_table(r)
        if ref is not None and _missing_table(conn, ref):
            if r.also_stage_of and r.also_stage_of in stage_of and r.references and r.column:
                # the referenced table doesn't exist yet: check the same-run stage only
                pred: sql.Composable = sql.SQL(
                    "EXISTS (SELECT 1 FROM {} x WHERE x.{} = s.{})"
                ).format(
                    q.table_ident(stage_of[r.also_stage_of]),
                    sql.Identifier(r.references.split(".")[2]),
                    sql.Identifier(r.column),
                )
                if r.allow_null:
                    pred = sql.SQL("(s.{} IS NULL OR {})").format(sql.Identifier(r.column), pred)
                r = r.model_copy(update={"check": pred.as_string(conn)})
            else:
                result.rules.append(
                    RuleResult(reg.rule_id, r.action, 0, status="skipped", message=f"{ref} missing")
                )
                continue
        if r.action == "quarantine":
            n = conn.execute(
                q.flag_failing(reg.rule_id, q.failing_ids(r, stage, stage_of=stage_of), stage)
            ).rowcount
            reasons[reg.rule_id] = r.reason_code
        else:
            n = int(_scalar(conn, q.count_failing(r, stage, stage_of=stage_of)))
            if r.action == "fail" and n > 0:
                fail_broken = True
            if n:
                log.warning(
                    "rule %s: %d rows of %s fail (%s)", reg.rule_id, n, entity.name, r.action
                )
        result.rules.append(RuleResult(reg.rule_id, r.action, n, message=r.reason_code))

    if quarantine:
        if entity.quarantine_table is None:
            raise ConfigError(f"entity {entity.name!r} has no quarantine table")
        ensure_quarantine(conn, entity.quarantine_table, stage)
        result.rows_quarantined = route_to_quarantine(
            conn,
            stage=stage,
            quarantine_table=entity.quarantine_table,
            run_id=run_id,
            reasons=reasons,
        )
    result.rows_out = int(_scalar(conn, sql.SQL("SELECT count(*) FROM {}").format(t)))
    base = result.rows_in - result.rows_deduplicated
    result.quarantine_share = result.rows_quarantined / base if base else 0.0

    share_rules = [s for s in stats if s.rule.metric == "quarantine_share"]
    if not share_rules:
        result.threshold = entity.quarantine.threshold
        if result.quarantine_share > entity.quarantine.threshold:
            if entity.quarantine.on_breach == "warn":
                log.warning(
                    "%s: quarantine share %.2f%% above threshold",
                    entity.name,
                    result.quarantine_share * 100,
                )
            else:
                fail_broken = True
    for reg in stats:
        r = reg.rule
        value = (
            result.quarantine_share
            if r.metric == "quarantine_share"
            else _as_float(_scalar(conn, q.metric_value(r, stage)))
        )
        breached = (r.min is not None and value < float(r.min)) or (
            r.max is not None and value > float(r.max)
        )
        if r.metric == "quarantine_share" and r.max is not None:
            result.threshold = float(r.max)
        if breached and r.action == "fail":
            fail_broken = True
        result.rules.append(
            RuleResult(
                reg.rule_id, r.action, 0, value=value, breached=breached, message=str(r.metric)
            )
        )

    if fail_broken:
        result.return_code = ReturnCode.QUALITY_THRESHOLD_BREACHED
    elif result.rows_quarantined:
        result.return_code = ReturnCode.SUCCESS_WITH_QUARANTINE
    else:
        result.return_code = ReturnCode.SUCCESS
    return result


def _as_float(value: Any) -> float:
    if value is None:
        return 0.0
    if isinstance(value, Decimal):
        return float(value)
    return float(value)


def log_result(conn: psycopg.Connection[Any], run_id: int, result: ValidationResult) -> None:
    """One ``ctl.step_log`` row per rule plus a summary; recompute the run's quarantined total
    from its quarantine tables (a re-validation never inflates it)."""

    def next_step() -> int:
        row = conn.execute(
            "SELECT COALESCE(max(step_no), 0) + 1 FROM ctl.step_log WHERE run_id = %s", (run_id,)
        ).fetchone()
        assert row is not None
        return int(row[0])

    for r in result.rules:
        message = json.dumps(
            {
                "action": r.action,
                "reason": r.message,
                **({"value": r.value, "breached": r.breached} if r.value is not None else {}),
            }
        )
        conn.execute(
            "INSERT INTO ctl.step_log (run_id, step_no, step, entity, status, rows, message,"
            " ended_at) VALUES (%s, %s, %s, %s, %s, %s, %s, now())",
            (run_id, next_step(), f"rule:{r.rule_id}", result.entity, r.status, r.rows, message),
        )
    summary = {
        "rows_in": result.rows_in,
        "fixed": result.rows_fixed,
        "deduplicated": result.rows_deduplicated,
        "quarantined": result.rows_quarantined,
        "rows_out": result.rows_out,
        "quarantine_share": round(result.quarantine_share, 6),
        "threshold": result.threshold,
    }
    status = (
        "failed" if result.return_code is ReturnCode.QUALITY_THRESHOLD_BREACHED else "succeeded"
    )
    conn.execute(
        "INSERT INTO ctl.step_log (run_id, step_no, step, entity, status, return_code, rows,"
        " message, ended_at) VALUES (%s, %s, 'validate', %s, %s, %s, %s, %s, now())",
        (
            run_id,
            next_step(),
            result.entity,
            status,
            int(result.return_code),
            result.rows_out,
            json.dumps(summary),
        ),
    )
    refresh_rows_quarantined(conn, run_id)
