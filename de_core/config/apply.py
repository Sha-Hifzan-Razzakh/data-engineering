"""Write a validated config into the four ``ctl`` metadata tables.

Runs in one transaction and is idempotent: applying the same config twice leaves the same
rows. Entities removed from the YAML are disabled, not deleted, so their watermarks survive.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta

import psycopg

from de_core.config.loader import LoadedConfig
from de_core.config.models import ResolvedEntity
from de_core.config.rules import RuleRow, expand_rule


@dataclass(frozen=True)
class ApplyResult:
    pipeline_id: str
    config_hash: str
    entities: int
    columns: int
    rules: int


def _rules(entity: ResolvedEntity) -> list[RuleRow]:
    rows: list[RuleRow] = []
    for column in entity.entity.columns:
        for rule in column.rules:
            rows.append(expand_rule(entity.pipeline_id, entity.name, column.target, rule))
    return rows


def apply(conn: psycopg.Connection, loaded: LoadedConfig) -> ApplyResult:
    """Upsert ``ctl.pipeline``, ``pipeline_entity``, ``column_map`` and ``quality_rule``."""
    cfg = loaded.config
    pid = cfg.pipeline.id
    entities = cfg.resolved_entities()
    n_columns = n_rules = 0
    with conn.transaction():
        conn.execute(
            """
            INSERT INTO ctl.pipeline (pipeline_id, version, owner, description, config_hash)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (pipeline_id) DO UPDATE SET
                version = EXCLUDED.version, owner = EXCLUDED.owner,
                description = EXCLUDED.description, config_hash = EXCLUDED.config_hash,
                enabled = true, applied_at = now()
            """,
            (pid, cfg.version, cfg.pipeline.owner, cfg.pipeline.description, loaded.config_hash),
        )
        conn.execute("DELETE FROM ctl.quality_rule WHERE pipeline_id = %s", (pid,))
        for ent in entities:
            e = ent.entity
            conn.execute(
                """
                INSERT INTO ctl.pipeline_entity (
                    pipeline_id, entity, source_table, bronze, silver, load_type, primary_key,
                    watermark_column, overlap, source_filter, dedup_order, quarantine_table,
                    enabled)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (pipeline_id, entity) DO UPDATE SET
                    source_table = EXCLUDED.source_table, bronze = EXCLUDED.bronze,
                    silver = EXCLUDED.silver, load_type = EXCLUDED.load_type,
                    primary_key = EXCLUDED.primary_key,
                    watermark_column = EXCLUDED.watermark_column, overlap = EXCLUDED.overlap,
                    source_filter = EXCLUDED.source_filter, dedup_order = EXCLUDED.dedup_order,
                    quarantine_table = EXCLUDED.quarantine_table, enabled = EXCLUDED.enabled
                """,
                (
                    pid,
                    e.name,
                    e.source_table,
                    e.bronze,
                    e.silver,
                    ent.load_type,
                    list(e.primary_key),
                    ent.watermark.column if ent.watermark else None,
                    ent.watermark.overlap if ent.watermark else timedelta(0),
                    e.source_filter,
                    list(e.dedup_order) or None,
                    ent.quarantine_table,
                    e.enabled,
                ),
            )
            conn.execute(
                "DELETE FROM ctl.column_map WHERE pipeline_id = %s AND entity = %s", (pid, e.name)
            )
            rules = _rules(ent)
            rule_ids: dict[str, list[str]] = {}
            for row in rules:
                rule_ids.setdefault(row.rule_id.split(".")[2], []).append(row.rule_id)
            for ordinal, col in enumerate(e.columns, start=1):
                conn.execute(
                    """
                    INSERT INTO ctl.column_map (
                        pipeline_id, entity, ordinal, source_columns, target_column,
                        target_type, transform, default_value, is_pii, "references",
                        on_missing, rule_ids)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    (
                        pid,
                        e.name,
                        ordinal,
                        col.source_columns,
                        col.target,
                        col.type,
                        col.transform,
                        col.default,
                        col.pii,
                        col.references,
                        col.on_missing,
                        rule_ids.get(col.target, []),
                    ),
                )
                n_columns += 1
            for row in rules:
                conn.execute(
                    """
                    INSERT INTO ctl.quality_rule
                        (rule_id, pipeline_id, entity, kind, expression, severity, action)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    """,
                    (
                        row.rule_id,
                        pid,
                        row.entity,
                        row.kind,
                        row.expression,
                        row.severity,
                        row.action,
                    ),
                )
                n_rules += 1
        names = [ent.name for ent in entities]
        conn.execute(
            "UPDATE ctl.pipeline_entity SET enabled = false"
            " WHERE pipeline_id = %s AND NOT (entity = ANY(%s))",
            (pid, names),
        )
    return ApplyResult(pid, loaded.config_hash, len(entities), n_columns, n_rules)
