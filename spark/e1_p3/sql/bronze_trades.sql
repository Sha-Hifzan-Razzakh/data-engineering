-- bronze.binance__trades: raw Binance spot trades, one row per CSV line (P3 columns tab, Bronze).
-- ${catalog} is substituted by the bronze task. Append-only; partitioned so a bad load can be
-- found and removed by file and day.
CREATE TABLE IF NOT EXISTS ${catalog}.bronze.binance__trades (
  trade_id       BIGINT    COMMENT 'Column 1 (trade Id)',
  price          STRING    COMMENT 'Column 2, decimal text as published',
  qty            STRING    COMMENT 'Column 3, base-asset quantity',
  quote_qty      STRING    COMMENT 'Column 4 (quoteQty), price x quantity in USDT',
  time           BIGINT    COMMENT 'Column 5, epoch ms before 2025-01-01, us from then on',
  is_buyer_maker STRING    COMMENT 'Column 6, True or False text',
  is_best_match  STRING    COMMENT 'Column 7, True or False text',
  symbol         STRING    NOT NULL COMMENT 'From the file name',
  period         STRING    NOT NULL COMMENT 'YYYY-MM or YYYY-MM-DD, from the file name',
  _source_ref    STRING    NOT NULL COMMENT 'File path (_metadata.file_path)',
  _source_line   BIGINT    COMMENT 'Not exposed by Auto Loader; null',
  _rescued_data  STRING    COMMENT 'Fields beyond the seven or values that failed to parse',
  _run_id        BIGINT    NOT NULL COMMENT 'Databricks job run id',
  _ingested_at   TIMESTAMP NOT NULL COMMENT 'UTC',
  _ingest_date   DATE      NOT NULL COMMENT 'Date of _ingested_at, partition column'
)
USING DELTA
PARTITIONED BY (symbol, _ingest_date)
COMMENT 'P3 bronze: Binance spot trades as published, loaded by Auto Loader';
