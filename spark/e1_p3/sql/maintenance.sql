-- P3 maintenance and benchmark logs (E1-PR-24). ${catalog} is substituted by the task.
-- All statements are idempotent.
CREATE SCHEMA IF NOT EXISTS ${catalog}.ctl;

CREATE TABLE IF NOT EXISTS ${catalog}.ctl.p3_maintenance (
  run_id            BIGINT    NOT NULL COMMENT 'Job run id',
  table_name        STRING    NOT NULL COMMENT 'Table the operation ran on',
  operation         STRING    NOT NULL COMMENT 'SET_PROPERTIES, OPTIMIZE, VACUUM or RESTORE',
  partition_filter  STRING             COMMENT 'trade_date >= first touched date; null = whole table',
  files_before      BIGINT             COMMENT 'numFiles from DESCRIBE DETAIL before',
  files_after       BIGINT             COMMENT 'numFiles from DESCRIBE DETAIL after',
  bytes_before      BIGINT             COMMENT 'sizeInBytes before',
  bytes_after       BIGINT             COMMENT 'sizeInBytes after',
  retention_hours   INT                COMMENT 'VACUUM only; 168 minimum unless forced',
  status            STRING    NOT NULL COMMENT 'succeeded, failed, dry_run or skipped',
  detail            STRING             COMMENT 'Average file size, properties changed or the RESTORE statement',
  started_at        TIMESTAMP NOT NULL COMMENT 'UTC',
  ended_at          TIMESTAMP          COMMENT 'UTC',
  CONSTRAINT p3_maintenance_op CHECK (operation IN ('SET_PROPERTIES', 'OPTIMIZE', 'VACUUM', 'RESTORE')),
  CONSTRAINT p3_maintenance_status CHECK (status IN ('succeeded', 'failed', 'dry_run', 'skipped'))
)
USING DELTA
COMMENT 'P3 storage maintenance log: one row per table and operation';

CREATE TABLE IF NOT EXISTS ${catalog}.ctl.p3_benchmark (
  run_id          BIGINT    NOT NULL COMMENT 'Job run id',
  symbol          STRING    NOT NULL COMMENT 'Busiest symbol in silver',
  trade_date      DATE      NOT NULL COMMENT 'Its busiest day',
  trade_count     BIGINT    NOT NULL COMMENT 'Silver trades that day',
  seconds         DOUBLE    NOT NULL COMMENT 'Wall-clock time of the minute and daily gold builds',
  target_seconds  INT       NOT NULL COMMENT '600: no task over 10 minutes',
  met             BOOLEAN   NOT NULL COMMENT 'seconds <= target_seconds',
  salt_buckets    INT       NOT NULL COMMENT 'Salting used (0 = off)',
  measured_at     TIMESTAMP NOT NULL COMMENT 'UTC'
)
USING DELTA
COMMENT 'P3 busiest-day gold build benchmark';
