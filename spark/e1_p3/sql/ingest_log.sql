-- bronze.binance__ingest_log: one row per downloaded file (P3 columns tab, Landing and control).
-- ${catalog} is substituted by the landing task (e1_bank_dev, e1_bank_prod, or e1_bank).
CREATE SCHEMA IF NOT EXISTS ${catalog}.bronze;

CREATE VOLUME IF NOT EXISTS ${catalog}.bronze.landing
  COMMENT 'Raw Binance ZIP files, one folder per symbol and period';

CREATE TABLE IF NOT EXISTS ${catalog}.bronze.binance__ingest_log (
  file_name         STRING    NOT NULL COMMENT 'Primary key, for example BTCUSDT-trades-2024-01.zip',
  symbol            STRING    NOT NULL COMMENT 'Upper case, from the path',
  granularity       STRING    NOT NULL COMMENT 'monthly or daily',
  period            STRING    NOT NULL COMMENT 'YYYY-MM or YYYY-MM-DD',
  checksum_expected STRING             COMMENT 'First 64 hex characters of the .CHECKSUM file',
  checksum_actual   STRING    NOT NULL COMMENT 'SHA-256 of the ZIP',
  status            STRING    NOT NULL COMMENT 'verified, CHECKSUM_MISMATCH, MISSING_CHECKSUM, loaded',
  line_count        BIGINT             COMMENT 'Data lines in the CSV, counted before Auto Loader reads it',
  time_unit         STRING             COMMENT 'ms or us, from the first data line',
  downloaded_at     TIMESTAMP NOT NULL COMMENT 'UTC',
  loaded_run_id     BIGINT             COMMENT 'Set by the bronze task when bronze holds the file',
  CONSTRAINT binance_ingest_log_pk PRIMARY KEY (file_name),
  CONSTRAINT binance_ingest_log_status CHECK (status IN ('verified', 'CHECKSUM_MISMATCH', 'MISSING_CHECKSUM', 'loaded')),
  CONSTRAINT binance_ingest_log_granularity CHECK (granularity IN ('monthly', 'daily'))
)
USING DELTA
COMMENT 'P3 landing log: every Binance file downloaded, with its checksum result';
