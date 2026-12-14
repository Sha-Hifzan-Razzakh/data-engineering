-- Control tables for the P4 streaming jobs (P4 columns tab). Idempotent; applied by
-- streaming.slot_guard (and later stream jobs), not an Alembic revision, so parallel
-- branches never create a second migration head.
CREATE SCHEMA IF NOT EXISTS ctl;

CREATE TABLE IF NOT EXISTS ctl.replication_slot (
    sampled_at          timestamptz NOT NULL,
    slot_name           text        NOT NULL,
    active              boolean     NOT NULL,
    retained_wal_bytes  bigint      NOT NULL,
    confirmed_flush_lsn pg_lsn,
    level               text        NOT NULL CHECK (level IN ('ok', 'warn', 'critical')),
    PRIMARY KEY (sampled_at, slot_name)
);

CREATE TABLE IF NOT EXISTS ctl.consumer_lag (
    sampled_at       timestamptz NOT NULL,
    job_name         text        NOT NULL,
    topic            text        NOT NULL,
    partition        int         NOT NULL,
    processed_offset bigint      NOT NULL,
    end_offset       bigint      NOT NULL,
    lag              bigint      NOT NULL,
    PRIMARY KEY (sampled_at, job_name, topic, partition)
);

CREATE TABLE IF NOT EXISTS ctl.stream_reconciliation (
    job_name           text    NOT NULL,
    batch_id           bigint  NOT NULL,
    topic              text    NOT NULL,
    partition          int     NOT NULL,
    start_offset       bigint  NOT NULL,
    end_offset         bigint  NOT NULL,
    messages_in        bigint  NOT NULL,
    rows_applied       bigint  NOT NULL,
    rows_skipped_older bigint  NOT NULL,
    rows_duplicate     bigint  NOT NULL,
    rows_dlq           bigint  NOT NULL,
    balanced           boolean NOT NULL,
    PRIMARY KEY (job_name, batch_id, topic, partition)
);
