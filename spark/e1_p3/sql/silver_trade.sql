-- P3 silver, quarantine and control tables (P3 columns tab). ${catalog} is substituted by
-- the silver task. All statements are idempotent.
CREATE SCHEMA IF NOT EXISTS ${catalog}.silver;
CREATE SCHEMA IF NOT EXISTS ${catalog}.quarantine;
CREATE SCHEMA IF NOT EXISTS ${catalog}.ctl;

CREATE TABLE IF NOT EXISTS ${catalog}.silver.trade (
  symbol          STRING        NOT NULL COMMENT 'Primary key with trade_id; Z-order column',
  trade_id        BIGINT        NOT NULL COMMENT 'Unique per symbol (S02)',
  price           DECIMAL(20,8) NOT NULL COMMENT 'Cast from bronze text; above zero (S01)',
  qty             DECIMAL(28,8) NOT NULL COMMENT 'Base-asset quantity; above zero (S01)',
  quote_qty       DECIMAL(28,8) NOT NULL COMMENT 'Price x quantity in USDT',
  trade_time_us   BIGINT        NOT NULL COMMENT 'time >= 10^15 kept (microseconds), else x 1,000',
  trade_ts        TIMESTAMP     NOT NULL COMMENT 'timestamp_micros(trade_time_us), UTC',
  trade_date      DATE          NOT NULL COMMENT 'to_date(trade_ts) in UTC; partition column',
  is_buyer_maker  BOOLEAN       NOT NULL COMMENT 'True/False text mapped; anything else quarantined',
  is_best_match   BOOLEAN                COMMENT 'Same mapping; null if empty',
  side            STRING        NOT NULL COMMENT 'Buyer is maker -> sell (taker sold); else buy',
  _source_ref     STRING        NOT NULL COMMENT 'Bronze file path',
  _run_id         BIGINT        NOT NULL COMMENT 'Run that wrote the row',
  _ingested_at    TIMESTAMP     NOT NULL COMMENT 'From bronze'
)
USING DELTA
PARTITIONED BY (trade_date)
COMMENT 'P3 silver: one row per Binance spot trade, MERGE key symbol + trade_id'
TBLPROPERTIES (
  'delta.deletedFileRetentionDuration' = 'interval 7 days',
  'delta.logRetentionDuration' = 'interval 30 days'
);

CREATE TABLE IF NOT EXISTS ${catalog}.quarantine.binance__trade (
  quarantine_id    STRING    NOT NULL COMMENT 'SHA-256 of _source_ref and raw_line; MERGE key',
  raw_line         STRING    NOT NULL COMMENT 'The line as read',
  symbol           STRING    NOT NULL COMMENT 'From the path',
  period           STRING    NOT NULL COMMENT 'YYYY-MM or YYYY-MM-DD, needed to re-check S03',
  _source_ref      STRING    NOT NULL COMMENT 'File path (Auto Loader exposes no line number)',
  rule_id          STRING    NOT NULL COMMENT 'B02, S01, S03 or DRIFT',
  reason           STRING    NOT NULL COMMENT 'Short text',
  status           STRING    NOT NULL COMMENT 'open, resolved, discarded',
  run_id           BIGINT    NOT NULL COMMENT 'Run that quarantined the line',
  resolved_run_id  BIGINT             COMMENT 'Run that resolved or discarded it',
  quarantined_at   TIMESTAMP NOT NULL COMMENT 'UTC',
  CONSTRAINT binance_trade_q_status CHECK (status IN ('open', 'resolved', 'discarded'))
)
USING DELTA
COMMENT 'P3 quarantine: trade lines that failed B02, S01, S03 or came from a drifted file';

CREATE TABLE IF NOT EXISTS ${catalog}.ctl.p3_run (
  run_id                 BIGINT    NOT NULL COMMENT 'Primary key, from the job run id',
  mode                   STRING    NOT NULL COMMENT 'daily, monthly_backfill or reprocess',
  symbols                STRING    NOT NULL COMMENT 'Comma list from the job parameter',
  started_at             TIMESTAMP NOT NULL COMMENT 'UTC',
  ended_at               TIMESTAMP          COMMENT 'UTC',
  status                 STRING    NOT NULL COMMENT 'running, succeeded, failed',
  return_code            INT                COMMENT '0-4, as in the Overview',
  files_loaded           INT       NOT NULL COMMENT 'Files reconciled in this run',
  rows_bronze            BIGINT    NOT NULL COMMENT 'Bronze rows of this run',
  rows_silver            BIGINT    NOT NULL COMMENT 'Rows inserted into silver',
  rows_quarantined       BIGINT    NOT NULL COMMENT 'Rows sent to quarantine',
  files_before_optimize  INT                COMMENT 'From DESCRIBE DETAIL (PR-24)',
  files_after_optimize   INT                COMMENT 'From DESCRIBE DETAIL (PR-24)',
  config_hash            STRING    NOT NULL COMMENT 'SHA-256 of databricks.yml',
  CONSTRAINT p3_run_pk PRIMARY KEY (run_id),
  CONSTRAINT p3_run_status CHECK (status IN ('running', 'succeeded', 'skipped', 'failed'))
)
USING DELTA
COMMENT 'P3 run log: one row per job run';

CREATE TABLE IF NOT EXISTS ${catalog}.ctl.p3_observation (
  run_id         BIGINT  NOT NULL COMMENT 'Primary key with symbol and metric',
  symbol         STRING  NOT NULL,
  metric         STRING  NOT NULL COMMENT 'freshness_hours, volume, trade_id_gaps',
  value          DOUBLE  NOT NULL,
  expected_low   DOUBLE           COMMENT 'Volume band: 7-day median -50%',
  expected_high  DOUBLE           COMMENT 'Volume band: 7-day median +50%; freshness: 48 h',
  breached       BOOLEAN NOT NULL
)
USING DELTA
COMMENT 'P3 health checks per run and symbol';

CREATE TABLE IF NOT EXISTS ${catalog}.ctl.p3_reconciliation (
  run_id             BIGINT  NOT NULL COMMENT 'Primary key with file_name',
  file_name          STRING  NOT NULL COMMENT 'Trades CSV name',
  line_count         BIGINT           COMMENT 'From bronze.binance__ingest_log',
  bronze_rows        BIGINT  NOT NULL,
  silver_rows        BIGINT  NOT NULL COMMENT 'Rows that passed, after duplicates were removed',
  quarantined_rows   BIGINT  NOT NULL,
  duplicate_rows     BIGINT  NOT NULL COMMENT 'Removed by S02 (keep the first)',
  missing_in_silver  BIGINT  NOT NULL COMMENT 'Passed rows silver does not hold: silent loss',
  matches            BOOLEAN NOT NULL COMMENT 'line_count = bronze = silver + quarantined + duplicates'
)
USING DELTA
COMMENT 'P3 per-file reconciliation; any false returns code 3 before gold';
