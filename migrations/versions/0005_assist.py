"""Assist: the analysis store and the analytics schema (docs/assist/SPEC.md section 9).

``assist`` holds conversations, analyses (one per answered question, with its plan, answer,
checks and trace), the evidence each analysis cited (with the time it was read and how current
its data was) and the recipe runs that fill the ``analytics`` marts. The marts themselves are
created by 0006, one table per recipe.

Revision ID: 0005
Revises: 0004
Create Date: 2026-12-22
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0005"
down_revision: str | None = "0004"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

SCHEMAS = ("assist", "analytics")

UPGRADE_SQL = """
CREATE TABLE assist.conversation (
    conversation_id  uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    title            text,
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE assist.analysis (
    analysis_id          uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    conversation_id      uuid        REFERENCES assist.conversation ON DELETE SET NULL,
    question             text        NOT NULL,
    standalone_question  text,
    status               text        NOT NULL CHECK (status IN
                             ('answered', 'partial', 'no_answer', 'flagged', 'error')),
    answer               jsonb       NOT NULL DEFAULT '{}',
    plan                 jsonb       NOT NULL DEFAULT '[]',
    checks               jsonb       NOT NULL DEFAULT '{}',
    trace                jsonb       NOT NULL DEFAULT '{}',
    requested_as_of      timestamptz,
    analysed_at          timestamptz NOT NULL DEFAULT now(),
    data_as_of_min       timestamptz,
    data_as_of_max       timestamptz,
    business_as_of_max   timestamptz,
    model                text,
    prompt_version       text,
    config_hash          char(64),
    latency_ms           integer     CHECK (latency_ms >= 0),
    tokens_in            integer     NOT NULL DEFAULT 0 CHECK (tokens_in >= 0),
    tokens_out           integer     NOT NULL DEFAULT 0 CHECK (tokens_out >= 0),
    cost_usd             numeric(10, 6) NOT NULL DEFAULT 0 CHECK (cost_usd >= 0),
    rerun_of             uuid        REFERENCES assist.analysis ON DELETE SET NULL,
    error                text,
    CHECK (data_as_of_min IS NULL OR data_as_of_max IS NULL OR data_as_of_min <= data_as_of_max)
);
CREATE INDEX analysis_analysed_idx ON assist.analysis (analysed_at DESC);
CREATE INDEX analysis_conversation_idx ON assist.analysis (conversation_id, analysed_at);
CREATE INDEX analysis_rerun_idx ON assist.analysis (rerun_of) WHERE rerun_of IS NOT NULL;

CREATE TABLE assist.message (
    conversation_id  uuid        NOT NULL REFERENCES assist.conversation ON DELETE CASCADE,
    seq              integer     NOT NULL CHECK (seq > 0),
    role             text        NOT NULL CHECK (role IN ('user', 'assistant')),
    text             text        NOT NULL,
    analysis_id      uuid        REFERENCES assist.analysis ON DELETE SET NULL,
    created_at       timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (conversation_id, seq)
);

CREATE TABLE assist.recipe_run (
    recipe_run_id   bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    recipe          text        NOT NULL,
    version         text        NOT NULL,
    params          jsonb       NOT NULL DEFAULT '{}',
    params_hash     char(64)    NOT NULL,
    fingerprint     char(64)    NOT NULL,
    status          text        NOT NULL DEFAULT 'running'
                        CHECK (status IN ('running', 'succeeded', 'failed')),
    triggered_by    text        NOT NULL CHECK (triggered_by IN
                        ('ui', 'api', 'cli', 'airflow', 'agent')),
    analysis_id     uuid        REFERENCES assist.analysis ON DELETE SET NULL,
    started_at      timestamptz NOT NULL DEFAULT now(),
    ended_at        timestamptz,
    analysed_at     timestamptz NOT NULL DEFAULT now(),
    data_as_of      timestamptz,
    business_as_of  timestamptz,
    run_ids         bigint[]    NOT NULL DEFAULT '{}',
    inputs          jsonb       NOT NULL DEFAULT '{}',
    rows_written    integer     NOT NULL DEFAULT 0 CHECK (rows_written >= 0),
    error           text,
    CHECK (ended_at IS NULL OR ended_at >= started_at),
    CHECK (status <> 'failed' OR error IS NOT NULL)
);
CREATE INDEX recipe_run_latest_idx ON assist.recipe_run (recipe, params_hash, started_at DESC);
CREATE INDEX recipe_run_fingerprint_idx ON assist.recipe_run (fingerprint)
    WHERE status = 'succeeded';

CREATE TABLE assist.analysis_source (
    analysis_id     uuid        NOT NULL REFERENCES assist.analysis ON DELETE CASCADE,
    label           text        NOT NULL CHECK (label ~ '^[DMS][0-9]+$'),
    kind            text        NOT NULL CHECK (kind IN ('query', 'mart', 'doc')),
    name            text        NOT NULL,
    params          jsonb       NOT NULL DEFAULT '{}',
    columns         text[],
    rows            jsonb,
    row_count       integer     CHECK (row_count >= 0),
    truncated       boolean     NOT NULL DEFAULT false,
    analysed_at     timestamptz NOT NULL,
    data_as_of      timestamptz,
    business_as_of  timestamptz,
    run_ids         bigint[]    NOT NULL DEFAULT '{}',
    recipe_run_id   bigint      REFERENCES assist.recipe_run ON DELETE SET NULL,
    doc_key         text,
    doc_version     text,
    section         text,
    commit_sha      text,
    text            text,
    PRIMARY KEY (analysis_id, label),
    CHECK (kind <> 'mart' OR recipe_run_id IS NOT NULL),
    CHECK (kind <> 'doc' OR doc_key IS NOT NULL)
);
CREATE INDEX analysis_source_runs_idx ON assist.analysis_source USING gin (run_ids);
CREATE INDEX analysis_source_recipe_run_idx ON assist.analysis_source (recipe_run_id)
    WHERE recipe_run_id IS NOT NULL;
"""

TABLES = ("analysis_source", "recipe_run", "message", "analysis", "conversation")


def upgrade() -> None:
    for schema in SCHEMAS:
        op.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    op.execute(UPGRADE_SQL)


def downgrade() -> None:
    for table in TABLES:
        op.execute(f"DROP TABLE IF EXISTS assist.{table}")
    for schema in reversed(SCHEMAS):
        op.execute(f"DROP SCHEMA IF EXISTS {schema}")
