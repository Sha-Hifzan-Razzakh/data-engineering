"""Create the tables a pipeline needs, from its config, idempotently.

``ensure_pipeline_tables`` creates, for every entity: the bronze table (payload layout for
API and file sources), the silver table, the unlogged staging table and the quarantine
table. Existing tables are evolved additively: a column added in the config is added to the
table (nullable); a column whose type changed is reported and handled by the entity's
``schema_drift.dropped_or_retyped`` policy. Nothing is ever dropped from silver or quarantine.

Table creation lives here rather than in Alembic revisions on purpose: these tables are
defined by each pipeline's YAML, and parallel pipeline branches would otherwise each add an
Alembic head.
"""

from __future__ import annotations

import logging
import warnings
from dataclasses import dataclass, field

import psycopg
from psycopg import sql

from de_core.config.models import ColumnSpec, PipelineConfig, ResolvedEntity
from de_core.errors import ConfigError, SchemaDriftError
from de_core.extract.landing import ensure_bronze_table
from de_core.extract.schema import SchemaDriftWarning
from de_core.metadata.discovery import read_columns
from de_core.pipeline.transforms import HELPERS_SQL, normalise_type
from de_core.sqlgen.builders import (
    AUDIT_COLUMNS,
    build_silver_ddl,
    build_staging_ddl,
    qualified,
    staging_table,
)

logger = logging.getLogger(__name__)

#: Columns every quarantine table carries after the entity's own (all nullable) columns.
QUARANTINE_COLUMNS: tuple[tuple[str, str], ...] = (
    ("rule_id", "text NOT NULL"),
    ("reason", "text NOT NULL"),
    ("status", "text NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'resolved', 'discarded'))"),
    ("resolved_run_id", "bigint"),
    ("_run_id", "bigint NOT NULL"),
    ("_ingested_at", "timestamptz NOT NULL DEFAULT now()"),
    ("_source_ref", "text"),
    ("payload", "jsonb"),
)


@dataclass
class TableReport:
    """What :func:`ensure_entity_tables` did for one entity."""

    entity: str
    created: list[str] = field(default_factory=list)
    columns_added: dict[str, list[str]] = field(default_factory=dict)
    retyped: dict[str, list[tuple[str, str, str]]] = field(default_factory=dict)

    @property
    def changed(self) -> bool:
        return bool(self.created or self.columns_added)


def ensure_helpers(conn: psycopg.Connection) -> None:
    """Create the ``stage.try_*`` cast helpers used by payload transforms."""
    conn.execute("CREATE SCHEMA IF NOT EXISTS stage")
    conn.execute(HELPERS_SQL)


def _split(name: str) -> tuple[str, str]:
    schema, _, table = name.partition(".")
    if not table:
        raise ConfigError(f"expected schema.table, got {name!r}")
    return schema, table


def build_quarantine_ddl(entity: ResolvedEntity) -> sql.Composed:
    """``CREATE TABLE IF NOT EXISTS`` for the entity's quarantine table."""
    if entity.quarantine_table is None:
        raise ConfigError(f"entity {entity.name!r} has no quarantine table")
    cols: list[sql.Composable] = []
    for col in entity.entity.columns:
        if col.type is None:
            raise ConfigError(f"{entity.name}.{col.target} needs a type to generate DDL")
        cols.append(sql.SQL("{} {}").format(sql.Identifier(col.target), sql.SQL(col.type)))
    cols += [sql.SQL("{} {}").format(sql.Identifier(n), sql.SQL(d)) for n, d in QUARANTINE_COLUMNS]
    return sql.SQL("CREATE TABLE IF NOT EXISTS {} (\n    {}\n)").format(
        qualified(entity.quarantine_table), sql.SQL(",\n    ").join(cols)
    )


def _evolve(
    conn: psycopg.Connection,
    table: str,
    columns: list[ColumnSpec],
    report: TableReport,
) -> None:
    """Add configured columns the table lacks (nullable); record retyped ones."""
    schema, name = _split(table)
    live = {c.name: c for c in read_columns(conn, schema, name)}
    for col in columns:
        assert col.type is not None
        have = live.get(col.target)
        if have is None:
            conn.execute(
                sql.SQL("ALTER TABLE {} ADD COLUMN IF NOT EXISTS {} {}").format(
                    qualified(table), sql.Identifier(col.target), sql.SQL(col.type)
                )
            )
            report.columns_added.setdefault(table, []).append(col.target)
        elif normalise_type(col.type) != normalise_type(have.data_type):
            report.retyped.setdefault(table, []).append(
                (col.target, normalise_type(col.type), have.data_type)
            )


def _staging_matches(conn: psycopg.Connection, entity: ResolvedEntity) -> bool:
    live = read_columns(conn, "stage", entity.name)
    if not live:
        return True
    expected = [c.target for c in entity.entity.columns] + [n for n, _ in AUDIT_COLUMNS]
    return [c.name for c in live] == expected


def ensure_entity_tables(
    conn: psycopg.Connection, entity: ResolvedEntity, *, payload_bronze: bool
) -> TableReport:
    """Create or evolve the bronze, silver, staging and quarantine tables of one entity."""
    report = TableReport(entity.name)
    e = entity.entity
    if payload_bronze:
        schema, name = _split(e.bronze)
        existed = bool(read_columns(conn, schema, name))
        ensure_bronze_table(conn, e.bronze, list(e.primary_key))
        if not existed:
            report.created.append(e.bronze)
    if e.silver is None:
        return report
    for table, ddl in (
        (e.silver, build_silver_ddl(entity)),
        (entity.quarantine_table, build_quarantine_ddl(entity)),
    ):
        assert table is not None
        schema, name = _split(table)
        if not read_columns(conn, schema, name):
            conn.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(schema)))
            conn.execute(ddl)
            report.created.append(table)
        else:
            _evolve(conn, table, list(e.columns), report)
    if not _staging_matches(conn, entity):
        conn.execute(sql.SQL("DROP TABLE {}").format(staging_table(entity)))
    if not read_columns(conn, "stage", entity.name):
        conn.execute(build_staging_ddl(entity))
        report.created.append(f"stage.{entity.name}")
    if report.retyped:
        detail = "; ".join(
            f"{table}.{c}: config {want}, table {have}"
            for table, items in report.retyped.items()
            for c, want, have in items
        )
        message = f"{entity.pipeline_id}.{entity.name}: retyped columns ({detail})"
        if entity.schema_drift.dropped_or_retyped == "fail":
            raise SchemaDriftError(message)
        warnings.warn(message, SchemaDriftWarning, stacklevel=2)
    return report


def ensure_pipeline_tables(conn: psycopg.Connection, config: PipelineConfig) -> list[TableReport]:
    """Create or evolve every enabled entity's tables, plus the cast helpers, in one transaction.

    Bronze uses the payload layout for ``http_json`` and ``file`` sources; Postgres sources
    copy source columns into bronze and are left to their extract step.
    """
    payload = config.source.type in {"http_json", "file"}
    reports: list[TableReport] = []
    with conn.transaction():
        ensure_helpers(conn)
        for entity in config.resolved_entities():
            if entity.entity.enabled:
                reports.append(ensure_entity_tables(conn, entity, payload_bronze=payload))
    for r in reports:
        if r.changed:
            logger.info(
                "tables ensured",
                extra={
                    "entity": r.entity,
                    "tables_created": r.created,
                    "columns_added": r.columns_added,
                },
            )
    return reports
