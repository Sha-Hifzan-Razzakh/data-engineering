-- ctl.gleif_load: one row per golden copy file loaded (full or delta), so the next run knows
-- which publish it has and whether a delta file can cover the gap.
CREATE SCHEMA IF NOT EXISTS ctl;

CREATE TABLE IF NOT EXISTS ctl.gleif_load (
    file_type     text        NOT NULL CHECK (file_type IN ('lei2', 'rr')),
    publish_id    text        NOT NULL,          -- YYYYMMDD-HHMM from the published file name
    published_at  timestamptz,                    -- publish_id as a UTC timestamp
    delta_type    text        CHECK (delta_type IN ('IntraDay', 'LastDay', 'LastWeek', 'LastMonth')),
    source_url    text        NOT NULL,
    run_id        bigint      NOT NULL,
    rows_read     bigint      NOT NULL,           -- rows in the file
    rows_kept     bigint      NOT NULL,           -- rows after the US/AE and watermark filters
    return_code   smallint    NOT NULL,
    loaded_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (file_type, publish_id, run_id)
);

CREATE INDEX IF NOT EXISTS gleif_load_latest ON ctl.gleif_load (file_type, published_at DESC);
