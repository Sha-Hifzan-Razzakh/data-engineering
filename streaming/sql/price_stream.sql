-- Sink and control tables for the price_minute stream and the stream operations jobs
-- (P4 columns tab: gold.price_minute_live, gold.late_price_event; P4 production features).
-- Idempotent; applied by streaming.ops.ddl.ensure_tables together with ctl_stream.sql, not an
-- Alembic revision, so parallel branches never create a second migration head.
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS ctl;

-- One bar per product and minute (tumbling 1-minute windows on trade_ts). Rebuilt from
-- gold.price_trade_seen for every minute a batch touches, so a rerun writes the same bar.
CREATE TABLE IF NOT EXISTS gold.price_minute_live (
    product_id    text           NOT NULL,
    minute_ts     timestamptz    NOT NULL,
    open          numeric(18,8)  NOT NULL,
    high          numeric(18,8)  NOT NULL,
    low           numeric(18,8)  NOT NULL,
    close         numeric(18,8)  NOT NULL,
    volume        numeric(28,10) NOT NULL,
    vwap          numeric(18,8)  NOT NULL,
    trade_count   integer        NOT NULL,
    close_aed     numeric(18,8)  NOT NULL,
    first_trade_ts timestamptz   NOT NULL,
    last_trade_ts  timestamptz   NOT NULL,
    is_final      boolean        NOT NULL DEFAULT false,
    updated_at    timestamptz    NOT NULL DEFAULT now(),
    PRIMARY KEY (product_id, minute_ts)
);
CREATE INDEX IF NOT EXISTS price_minute_open_idx
    ON gold.price_minute_live (minute_ts) WHERE NOT is_final;

-- Trades that arrived after the watermark had passed them: never counted in a bar.
CREATE TABLE IF NOT EXISTS gold.late_price_event (
    product_id      text           NOT NULL,
    trade_id        text           NOT NULL,
    trade_ts        timestamptz    NOT NULL,
    arrived_ts      timestamptz    NOT NULL,
    lateness_s      integer        NOT NULL,
    price           numeric(18,8)  NOT NULL,
    size            numeric(28,10) NOT NULL,
    watermark_ts    timestamptz    NOT NULL,
    kafka_partition integer        NOT NULL,
    kafka_offset    bigint         NOT NULL,
    PRIMARY KEY (product_id, trade_id)
);

-- Every counted trade, once (dedup on product_id + trade_id, across batches and reconnect
-- snapshots). Kept for `retention` past the watermark, then pruned.
CREATE TABLE IF NOT EXISTS gold.price_trade_seen (
    product_id      text           NOT NULL,
    trade_id        text           NOT NULL,
    trade_ts        timestamptz    NOT NULL,
    price           numeric(18,8)  NOT NULL,
    size            numeric(28,10) NOT NULL,
    kafka_partition integer        NOT NULL,
    kafka_offset    bigint         NOT NULL,
    ingested_at     timestamptz    NOT NULL DEFAULT now(),
    PRIMARY KEY (product_id, trade_id)
);
CREATE INDEX IF NOT EXISTS price_trade_seen_minute_idx
    ON gold.price_trade_seen (product_id, trade_ts);

-- Event-time watermark per streaming job: max event time seen minus the allowed lateness.
-- Kept in Postgres (not only in the Spark checkpoint) so late trades are judged against the
-- same watermark after a restart or an offset reset.
CREATE TABLE IF NOT EXISTS ctl.stream_watermark (
    job_name     text        PRIMARY KEY,
    max_event_ts timestamptz NOT NULL,
    watermark_ts timestamptz NOT NULL,
    delay_s      integer     NOT NULL,
    updated_at   timestamptz NOT NULL DEFAULT now()
);

-- Coinbase sequence_num gaps per websocket connection (the producer only logged them).
CREATE TABLE IF NOT EXISTS ctl.coinbase_sequence_gap (
    connection_id text        NOT NULL,
    expected      bigint      NOT NULL,
    received      bigint      NOT NULL,
    missing       bigint      NOT NULL,
    detected_at   timestamptz NOT NULL,
    recorded_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (connection_id, expected)
);

-- Rule L01: commit-to-sink latency percentiles per stream, one row per check.
CREATE TABLE IF NOT EXISTS ctl.stream_latency_check (
    checked_at     timestamptz NOT NULL,
    stream         text        NOT NULL,
    window_minutes integer     NOT NULL,
    events         bigint      NOT NULL,
    p50_ms         integer,
    p95_ms         integer,
    target_ms      integer     NOT NULL,
    breached       boolean     NOT NULL,
    sustained      boolean     NOT NULL,
    PRIMARY KEY (checked_at, stream)
);
