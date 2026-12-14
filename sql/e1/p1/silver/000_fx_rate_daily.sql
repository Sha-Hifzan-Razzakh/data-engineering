-- Epic 1 / P1: ECB reference rates landed raw, and daily AED rates in silver (ADR-007).
-- Idempotent: safe to run before every FX load and every gold build.
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;

-- Raw ECB observations, append-only, one row per currency and ECB working day per load.
CREATE TABLE IF NOT EXISTS bronze.ecb__exr (
    currency      char(3)        NOT NULL,
    time_period   date           NOT NULL,
    obs_value     numeric(18, 6) NOT NULL,
    series_key    text,
    _run_id       bigint,
    _ingested_at  timestamptz    NOT NULL DEFAULT now(),
    _source_ref   text           NOT NULL
);
CREATE INDEX IF NOT EXISTS ecb__exr_currency_period_idx
    ON bronze.ecb__exr (currency, time_period);

-- One row per currency and calendar day. aed_per_unit is AED for one unit of the currency:
--   USD: the 3.6725 peg; CZK: (USD per EUR / CZK per EUR) x 3.6725; AED: 1.
CREATE TABLE IF NOT EXISTS silver.fx_rate_daily (
    currency              char(3)        NOT NULL CHECK (currency IN ('USD', 'CZK', 'AED')),
    rate_date             date           NOT NULL,
    per_eur               numeric(18, 6) NOT NULL CHECK (per_eur > 0),
    aed_per_unit          numeric(18, 8) NOT NULL CHECK (aed_per_unit > 0),
    source_date           date           NOT NULL CHECK (source_date <= rate_date),
    rate_carried_forward  boolean        NOT NULL,
    _run_id               bigint,
    _updated_at           timestamptz    NOT NULL DEFAULT now(),
    PRIMARY KEY (currency, rate_date),
    CHECK (rate_carried_forward = (source_date < rate_date))
);
