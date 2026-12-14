-- P3 gold market tables (P3 columns tab, Gold). ${catalog} is substituted by the gold task.
-- All statements are idempotent. Gold rebuilds only the trade dates a run touched, with
-- replaceWhere on trade_date, so reruns give the same rows.
CREATE SCHEMA IF NOT EXISTS ${catalog}.gold;

CREATE TABLE IF NOT EXISTS ${catalog}.gold.dim_symbol (
  symbol            STRING  NOT NULL COMMENT 'Primary key; from the job parameter',
  base_asset        STRING  NOT NULL COMMENT 'Symbol minus the USDT suffix',
  quote_asset       STRING  NOT NULL COMMENT 'USDT',
  in_treasury_book  BOOLEAN NOT NULL COMMENT 'True for the configured symbols',
  first_trade_date  DATE             COMMENT 'Min trade_date seen in silver; only widens',
  last_trade_date   DATE             COMMENT 'Max trade_date seen in silver; only widens',
  CONSTRAINT dim_symbol_pk PRIMARY KEY (symbol)
)
USING DELTA
COMMENT 'P3 gold: one row per treasury symbol';

CREATE TABLE IF NOT EXISTS ${catalog}.gold.ohlcv_minute (
  symbol                STRING        NOT NULL COMMENT 'Primary key with minute_ts',
  minute_ts             TIMESTAMP     NOT NULL COMMENT 'date_trunc(minute, trade_ts), UTC',
  trade_date            DATE          NOT NULL COMMENT 'to_date(minute_ts); partition column',
  open                  DECIMAL(20,8) NOT NULL COMMENT 'Price of the first trade by trade_time_us, then trade_id',
  high                  DECIMAL(20,8) NOT NULL COMMENT 'Max price',
  low                   DECIMAL(20,8) NOT NULL COMMENT 'Min price',
  close                 DECIMAL(20,8) NOT NULL COMMENT 'Price of the last trade by the same order',
  volume                DECIMAL(28,8) NOT NULL COMMENT 'Sum of qty',
  quote_volume          DECIMAL(28,8) NOT NULL COMMENT 'Sum of quote_qty, USDT',
  taker_buy_volume      DECIMAL(28,8) NOT NULL COMMENT 'Sum of qty where side = buy',
  trade_count           BIGINT        NOT NULL COMMENT 'Trades in the minute; sums to silver per day (G01)',
  vwap                  DECIMAL(20,8) NOT NULL COMMENT 'quote_volume / volume',
  close_aed             DECIMAL(20,8) NOT NULL COMMENT 'close x AED per USD (USDT treated as USD)',
  rate_carried_forward  BOOLEAN       NOT NULL COMMENT 'From fx_rate_daily; false on the peg fallback',
  CONSTRAINT ohlcv_minute_pk PRIMARY KEY (symbol, minute_ts)
)
USING DELTA
PARTITIONED BY (trade_date)
COMMENT 'P3 gold: one bar per symbol per minute with at least one trade';

CREATE TABLE IF NOT EXISTS ${catalog}.gold.symbol_daily (
  symbol                      STRING        NOT NULL COMMENT 'Primary key with trade_date',
  trade_date                  DATE          NOT NULL,
  open                        DECIMAL(20,8) NOT NULL COMMENT 'First minute open',
  high                        DECIMAL(20,8) NOT NULL COMMENT 'Max minute high',
  low                         DECIMAL(20,8) NOT NULL COMMENT 'Min minute low',
  close                       DECIMAL(20,8) NOT NULL COMMENT 'Last minute close',
  volume                      DECIMAL(28,8) NOT NULL COMMENT 'Sum of minute volume',
  quote_volume_usd            DECIMAL(28,8) NOT NULL COMMENT 'Sum of minute quote volume',
  quote_volume_aed            DECIMAL(28,2) NOT NULL COMMENT 'quote_volume_usd x AED per USD',
  vwap_usd                    DECIMAL(20,8) NOT NULL COMMENT 'quote_volume_usd / volume',
  vwap_aed                    DECIMAL(20,8) NOT NULL COMMENT 'vwap_usd x AED per USD',
  trade_count                 BIGINT        NOT NULL COMMENT 'Sum of minute counts; equals silver (G01)',
  buyer_maker_share           DECIMAL(5,4)  NOT NULL COMMENT 'Share of trades with is_buyer_maker true',
  minutes_with_trades         INT           NOT NULL COMMENT 'Bars that day, at most 1,440',
  realised_volatility         DOUBLE                 COMMENT 'sqrt(sum ln(close_i/close_i-1)^2); null under 2 bars',
  realised_volatility_annual  DOUBLE                 COMMENT 'Daily value x sqrt(365)',
  trade_id_gaps               BIGINT        NOT NULL COMMENT 'Missing ids between min and max trade_id (S04)',
  rate_carried_forward        BOOLEAN       NOT NULL COMMENT 'From fx_rate_daily; false on the peg fallback',
  CONSTRAINT symbol_daily_pk PRIMARY KEY (symbol, trade_date)
)
USING DELTA
PARTITIONED BY (trade_date)
COMMENT 'P3 gold: one row per symbol per trade date';
