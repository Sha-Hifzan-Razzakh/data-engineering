-- Gold sink tables for the balance_and_alerts stream (P4 columns tab, sink tables).
-- Idempotent; applied by streaming.spark.pg_sink.ensure_tables, not an Alembic revision,
-- so parallel branches never create a second migration head.
CREATE SCHEMA IF NOT EXISTS gold;

-- Reference row per account. AccountOpened fills it; an event that arrives first creates
-- an inferred row (late-arriving dimension) that AccountOpened later completes in place.
CREATE TABLE IF NOT EXISTS gold.account_ref (
    account_id      bigint      PRIMARY KEY,
    district_id     integer,
    owner_client_id bigint,
    opened_date     date,
    is_inferred     boolean     NOT NULL,
    inferred_at     timestamptz,
    updated_at      timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS account_ref_inferred_idx
    ON gold.account_ref (inferred_at) WHERE is_inferred;

-- Latest balance per account from TransactionPosted; older events never overwrite newer.
CREATE TABLE IF NOT EXISTS gold.account_balance_live (
    account_id      bigint        PRIMARY KEY,
    balance_czk     numeric(12,2) NOT NULL,
    balance_aed     numeric(12,2) NOT NULL,
    last_trans_id   bigint        NOT NULL,
    last_trans_date date          NOT NULL,
    last_event_id   uuid          NOT NULL,
    last_event_ts   timestamptz   NOT NULL,
    updated_at      timestamptz   NOT NULL DEFAULT now()
);

-- One alert per rule, account and window (alert_id = SHA-256 of the three).
CREATE TABLE IF NOT EXISTS gold.alert (
    alert_id        char(64)      PRIMARY KEY,
    rule            text          NOT NULL,
    severity        text          NOT NULL,
    account_id      bigint        NOT NULL,
    window_start    timestamptz   NOT NULL,
    first_trans_id  bigint,
    amount_aed      numeric(12,2),
    balance_aed     numeric(12,2),
    threshold_aed   numeric(12,2),
    first_event_ts  timestamptz   NOT NULL,
    last_event_ts   timestamptz   NOT NULL,
    occurrences     integer       NOT NULL,
    detected_ts     timestamptz   NOT NULL DEFAULT now(),
    delivery_status text          NOT NULL DEFAULT 'pending'
        CHECK (delivery_status IN ('pending', 'sent', 'dead_lettered')),
    delivered_at    timestamptz
);
CREATE INDEX IF NOT EXISTS alert_pending_idx ON gold.alert (detected_ts)
    WHERE delivery_status = 'pending';
CREATE INDEX IF NOT EXISTS alert_account_idx ON gold.alert (account_id, rule);

-- Every event that hit an alert, once. occurrences = count of rows here, so a replayed
-- batch never double counts (exactly-once effect on the alert table).
CREATE TABLE IF NOT EXISTS gold.alert_event (
    alert_id    char(64)      NOT NULL REFERENCES gold.alert (alert_id) ON DELETE CASCADE,
    event_id    text          NOT NULL,
    event_ts    timestamptz   NOT NULL,
    trans_id    bigint,
    amount_aed  numeric(12,2),
    balance_aed numeric(12,2),
    PRIMARY KEY (alert_id, event_id)
);

-- Debits per account and transaction date, for DEBIT_BURST (counts across batches).
CREATE TABLE IF NOT EXISTS gold.account_debit_event (
    trans_id    bigint      PRIMARY KEY,
    account_id  bigint      NOT NULL,
    trans_date  date        NOT NULL,
    event_id    text        NOT NULL,
    event_ts    timestamptz NOT NULL,
    amount_aed  numeric(12,2)
);
CREATE INDEX IF NOT EXISTS account_debit_event_day_idx
    ON gold.account_debit_event (account_id, trans_date);

-- Commit-to-sink latency per event, kept 7 days.
CREATE TABLE IF NOT EXISTS gold.stream_latency (
    stream     text        NOT NULL,
    event_ref  text        NOT NULL,
    commit_ts  timestamptz NOT NULL,
    kafka_ts   timestamptz NOT NULL,
    sink_ts    timestamptz NOT NULL,
    latency_ms integer     NOT NULL,
    PRIMARY KEY (stream, event_ref)
);
CREATE INDEX IF NOT EXISTS stream_latency_sink_idx ON gold.stream_latency (sink_ts);
