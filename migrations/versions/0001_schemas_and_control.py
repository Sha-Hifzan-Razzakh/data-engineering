"""Schemas and control tables for Epic 1.

Creates the seven layer schemas and every ctl table the engine needs: pipeline metadata
(pipeline, pipeline_entity, column_map, quality_rule), state (watermark), audit (run, step_log)
and checks (reconciliation, observation).

Revision ID: 0001
Revises:
Create Date: 2026-12-11
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0001"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

SCHEMAS = ("src", "bronze", "silver", "gold", "quarantine", "ctl", "stage")

UPGRADE_SQL = """
CREATE TABLE ctl.pipeline (
    pipeline_id   text PRIMARY KEY,
    version       integer NOT NULL CHECK (version > 0),
    owner         text NOT NULL,
    description   text,
    config_hash   char(64) NOT NULL,
    enabled       boolean NOT NULL DEFAULT true,
    applied_at    timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE ctl.pipeline_entity (
    pipeline_id       text NOT NULL REFERENCES ctl.pipeline ON DELETE CASCADE,
    entity            text NOT NULL,
    source_table      text NOT NULL,
    bronze            text NOT NULL,
    silver            text,
    load_type         text NOT NULL CHECK (load_type IN ('full', 'watermark', 'cdc')),
    primary_key       text[] NOT NULL CHECK (cardinality(primary_key) > 0),
    watermark_column  text,
    overlap           interval NOT NULL DEFAULT interval '0',
    source_filter     text,
    dedup_order       text[],
    quarantine_table  text,
    enabled           boolean NOT NULL DEFAULT true,
    PRIMARY KEY (pipeline_id, entity),
    CHECK (load_type <> 'watermark' OR watermark_column IS NOT NULL)
);

CREATE TABLE ctl.column_map (
    pipeline_id     text NOT NULL,
    entity          text NOT NULL,
    ordinal         integer NOT NULL CHECK (ordinal > 0),
    source_columns  text[] NOT NULL CHECK (cardinality(source_columns) > 0),
    target_column   text NOT NULL,
    target_type     text,
    transform       text,
    default_value   text,
    is_pii          boolean NOT NULL DEFAULT false,
    "references"    text,
    on_missing      text CHECK (on_missing IN ('quarantine', 'inferred_member', 'null')),
    rule_ids        text[] NOT NULL DEFAULT '{}',
    PRIMARY KEY (pipeline_id, entity, ordinal),
    UNIQUE (pipeline_id, entity, target_column),
    FOREIGN KEY (pipeline_id, entity) REFERENCES ctl.pipeline_entity ON DELETE CASCADE
);

CREATE TABLE ctl.quality_rule (
    rule_id      text PRIMARY KEY,
    pipeline_id  text NOT NULL,
    entity       text NOT NULL,
    kind         text NOT NULL CHECK (kind IN ('null', 'unique', 'range', 'allowed', 'regex',
                     'reference', 'cross_column', 'cross_table', 'statistical')),
    expression   text NOT NULL,
    severity     text NOT NULL CHECK (severity IN ('warn', 'error')),
    action       text NOT NULL CHECK (action IN ('quarantine', 'warn', 'fail', 'fix')),
    enabled      boolean NOT NULL DEFAULT true,
    FOREIGN KEY (pipeline_id, entity) REFERENCES ctl.pipeline_entity ON DELETE CASCADE
);
CREATE INDEX quality_rule_entity_idx ON ctl.quality_rule (pipeline_id, entity);

CREATE TABLE ctl.run (
    run_id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    pipeline_id       text NOT NULL REFERENCES ctl.pipeline,
    config_hash       char(64) NOT NULL,
    params            jsonb NOT NULL DEFAULT '{}',
    started_at        timestamptz NOT NULL DEFAULT now(),
    ended_at          timestamptz,
    status            text NOT NULL DEFAULT 'running'
                          CHECK (status IN ('running', 'succeeded', 'failed', 'skipped')),
    return_code       smallint CHECK (return_code BETWEEN 0 AND 4),
    rows_read         bigint NOT NULL DEFAULT 0 CHECK (rows_read >= 0),
    rows_written      bigint NOT NULL DEFAULT 0 CHECK (rows_written >= 0),
    rows_quarantined  bigint NOT NULL DEFAULT 0 CHECK (rows_quarantined >= 0),
    CHECK (ended_at IS NULL OR ended_at >= started_at),
    CHECK (status = 'running' OR return_code IS NOT NULL)
);
CREATE INDEX run_pipeline_started_idx ON ctl.run (pipeline_id, started_at DESC);

CREATE TABLE ctl.step_log (
    run_id    bigint NOT NULL REFERENCES ctl.run ON DELETE CASCADE,
    step_no   integer NOT NULL CHECK (step_no > 0),
    step      text NOT NULL,
    entity    text,
    status    text NOT NULL CHECK (status IN ('running', 'succeeded', 'failed', 'skipped')),
    return_code smallint CHECK (return_code BETWEEN 0 AND 4),
    rows      bigint CHECK (rows >= 0),
    message   text,
    started_at timestamptz NOT NULL DEFAULT now(),
    ended_at  timestamptz,
    PRIMARY KEY (run_id, step_no)
);

CREATE TABLE ctl.watermark (
    pipeline_id  text NOT NULL,
    entity       text NOT NULL,
    last_value   text,
    last_run_id  bigint REFERENCES ctl.run,
    updated_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (pipeline_id, entity),
    FOREIGN KEY (pipeline_id, entity) REFERENCES ctl.pipeline_entity ON DELETE CASCADE
);

CREATE TABLE ctl.reconciliation (
    run_id          bigint NOT NULL REFERENCES ctl.run ON DELETE CASCADE,
    entity          text NOT NULL,
    layer           text NOT NULL CHECK (layer IN ('src', 'api', 'file', 'bronze', 'silver',
                        'quarantine', 'gold', 'sink')),
    row_count       bigint NOT NULL CHECK (row_count >= 0),
    amount_total    numeric(18, 2),
    matches_source  boolean,
    checked_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, entity, layer)
);

CREATE TABLE ctl.observation (
    run_id         bigint NOT NULL REFERENCES ctl.run ON DELETE CASCADE,
    entity         text NOT NULL,
    metric         text NOT NULL,
    value          numeric,
    expected_low   numeric,
    expected_high  numeric,
    breached       boolean NOT NULL DEFAULT false,
    observed_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, entity, metric),
    CHECK (expected_low IS NULL OR expected_high IS NULL OR expected_low <= expected_high)
);
CREATE INDEX observation_breached_idx ON ctl.observation (entity, metric) WHERE breached;
"""

CONTROL_TABLES = (
    "observation",
    "reconciliation",
    "watermark",
    "step_log",
    "run",
    "quality_rule",
    "column_map",
    "pipeline_entity",
    "pipeline",
)


def upgrade() -> None:
    for schema in SCHEMAS:
        op.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    op.execute(UPGRADE_SQL)


def downgrade() -> None:
    for table in CONTROL_TABLES:
        op.execute(f"DROP TABLE IF EXISTS ctl.{table}")
    for schema in reversed(SCHEMAS):
        op.execute(f"DROP SCHEMA IF EXISTS {schema}")
