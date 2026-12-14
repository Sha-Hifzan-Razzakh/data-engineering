"""Transactional outbox and CDC prerequisites for P4.

``src.outbox`` holds one row per business event (AccountOpened, TransactionPosted,
LoanStatusChanged). The replay writes it in the same transaction as the change it describes,
and Debezium's outbox event router publishes it to ``e1bank.events.account``.
``src.debezium_heartbeat`` gives the heartbeat action query something to write, so the
replication slots keep advancing on quiet days. The captured tables switch to
``REPLICA IDENTITY FULL`` so change events carry the whole ``before`` row.

Revision ID: 0004
Revises: 0003
Create Date: 2026-12-11
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0004"
down_revision: str | None = "0003"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

CAPTURED = ("transaction", "account", "loan")

UPGRADE_SQL = """
CREATE TABLE src.outbox (
    event_id        uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_type  text        NOT NULL,
    aggregate_id    text        NOT NULL,
    event_type      text        NOT NULL
        CONSTRAINT outbox_event_type_check
        CHECK (event_type IN ('AccountOpened', 'TransactionPosted', 'LoanStatusChanged')),
    event_version   smallint    NOT NULL DEFAULT 1 CHECK (event_version >= 1),
    payload         jsonb       NOT NULL,
    created_at      timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX outbox_created_at_idx ON src.outbox (created_at);
CREATE INDEX outbox_aggregate_idx ON src.outbox (aggregate_type, aggregate_id);
COMMENT ON TABLE src.outbox IS
    'Transactional outbox: one business event per row, written in the same transaction as the '
    'change; routed by Debezium to e1bank.events.<aggregate_type>; pruned after 7 days.';

CREATE TABLE src.debezium_heartbeat (
    slot_name  text        PRIMARY KEY,
    beat_at    timestamptz NOT NULL
);
COMMENT ON TABLE src.debezium_heartbeat IS
    'Written by Debezium heartbeat.action.query so replication slots advance on quiet days.';

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'debezium') THEN
        GRANT SELECT ON src.outbox TO debezium;
        GRANT SELECT, INSERT, UPDATE ON src.debezium_heartbeat TO debezium;
    END IF;
END
$$;
"""


def upgrade() -> None:
    op.execute(UPGRADE_SQL)
    for table in CAPTURED:
        op.execute(f"ALTER TABLE src.{table} REPLICA IDENTITY FULL")


def downgrade() -> None:
    for table in CAPTURED:
        op.execute(f"ALTER TABLE src.{table} REPLICA IDENTITY DEFAULT")
    op.execute("DROP TABLE IF EXISTS src.debezium_heartbeat")
    op.execute("DROP TABLE IF EXISTS src.outbox")
