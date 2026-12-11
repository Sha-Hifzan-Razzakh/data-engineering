"""API extract log and response schema snapshots (P2 columns tab).

``ctl.api_extract`` keeps one row per HTTP call or file download with the page, status,
rows returned, the total the API reported, retries and duration. ``ctl.schema_snapshot``
keeps every JSON path seen per source and entity, with its type and whether it is
expected, new or missing.

Revision ID: 0003
Revises: 0002
Create Date: 2026-12-11
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0003"
# Linear chain 0001 -> 0002 (src Berka, PR-05) -> 0003 (this). Re-pointed from 0001 when the
# P1 and P2 lines were integrated in E1-PR-15.
down_revision: str | None = "0002"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

UPGRADE_SQL = """
CREATE TABLE ctl.api_extract (
    extract_id             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id                 bigint NOT NULL REFERENCES ctl.run ON DELETE CASCADE,
    source                 text NOT NULL,
    endpoint               text NOT NULL,
    params_hash            char(64) NOT NULL,
    page                   integer CHECK (page IS NULL OR page > 0),
    http_status            smallint CHECK (http_status IS NULL OR http_status BETWEEN 100 AND 599),
    rows_returned          integer NOT NULL CHECK (rows_returned >= 0),
    source_reported_total  integer CHECK (source_reported_total >= 0),
    retry_count            smallint NOT NULL DEFAULT 0 CHECK (retry_count >= 0),
    duration_ms            integer NOT NULL CHECK (duration_ms >= 0),
    extracted_at           timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX api_extract_run_idx ON ctl.api_extract (run_id);
CREATE INDEX api_extract_source_idx ON ctl.api_extract (source, extracted_at);

CREATE TABLE ctl.schema_snapshot (
    source             text NOT NULL,
    entity             text NOT NULL,
    field_name         text NOT NULL,
    json_type_seen     text NOT NULL
                           CHECK (json_type_seen IN ('string', 'number', 'boolean', 'object',
                                                     'array', 'null')),
    first_seen_run_id  bigint NOT NULL,
    last_seen_run_id   bigint NOT NULL,
    status             text NOT NULL CHECK (status IN ('expected', 'new', 'missing')),
    PRIMARY KEY (source, entity, field_name),
    CHECK (last_seen_run_id >= first_seen_run_id)
);
"""


def upgrade() -> None:
    op.execute(UPGRADE_SQL)


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS ctl.schema_snapshot")
    op.execute("DROP TABLE IF EXISTS ctl.api_extract")
