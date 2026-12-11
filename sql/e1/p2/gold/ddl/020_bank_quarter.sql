-- gold.bank_quarter: one row per FDIC bank per quarter, money in US dollars and AED
-- (AED = USD x 3.6725, the dirham's peg). P2 columns tab. Idempotent.
CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS gold.bank_quarter (
    cert                   integer NOT NULL,
    quarter_end_date_sk    integer NOT NULL,          -- yyyymmdd of the quarter end
    quarter                char(6) NOT NULL,          -- YYYYQn
    counterparty_sk        bigint NOT NULL DEFAULT -1, -- -1 until P5 matches the bank
    bank_name              text NOT NULL,             -- name at load time
    assets_usd             numeric(18,0),
    assets_aed             numeric(18,0),
    deposits_usd           numeric(18,0),
    deposits_aed           numeric(18,0),
    net_income_usd         numeric(18,0),
    net_income_aed         numeric(18,0),
    deposits_to_assets     numeric(6,4),              -- null when assets are zero
    assets_qoq_change_pct  numeric(8,2),              -- null for a bank's first quarter
    _source_run_id         bigint NOT NULL,           -- silver _run_id this row was built from
    _run_id                bigint NOT NULL,           -- gold run that last wrote the row
    _updated_at            timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (cert, quarter_end_date_sk)
);

CREATE INDEX IF NOT EXISTS bank_quarter_quarter_idx ON gold.bank_quarter (quarter_end_date_sk);
CREATE INDEX IF NOT EXISTS bank_quarter_run_idx ON gold.bank_quarter (_run_id);
