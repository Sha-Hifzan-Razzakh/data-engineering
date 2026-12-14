-- Epic 1 / P1 gold facts. Idempotent: run before every facts build (after 001_dimensions.sql).
--   fact_transaction            transaction grain, partitioned by month of trans_date
--   fact_account_balance_daily  periodic snapshot: one row per open account per day
--   fact_loan                   accumulating snapshot: one row per loan, updated in place
--   agg_account_month           account x month aggregate over the two facts above
--   facts_state                 the silver run id each facts build has caught up to

CREATE TABLE IF NOT EXISTS gold.fact_transaction (
    trans_id                   bigint        NOT NULL,          -- degenerate key
    trans_date                 date          NOT NULL,          -- partition key
    date_sk                    integer       NOT NULL REFERENCES gold.dim_date,
    account_sk                 bigint        NOT NULL REFERENCES gold.dim_account,
    owner_client_sk            bigint        NOT NULL REFERENCES gold.dim_client,
    district_sk                integer       NOT NULL REFERENCES gold.dim_district,
    direction                  text          NOT NULL CHECK (direction IN ('credit', 'debit')),
    operation                  text          NOT NULL,
    category                   text          NOT NULL,
    counterparty_bank          char(2),
    amount_czk                 numeric(12,2) NOT NULL CHECK (amount_czk >= 0),
    signed_amount_czk          numeric(12,2) NOT NULL,
    amount_aed                 numeric(12,2) NOT NULL,
    signed_amount_aed          numeric(12,2) NOT NULL,
    balance_czk                numeric(12,2) NOT NULL,
    balance_aed                numeric(12,2) NOT NULL,
    rate_carried_forward       boolean       NOT NULL,
    client_age_at_transaction  smallint,                        -- null for unknown/inferred owners
    _run_id                    bigint        NOT NULL,
    _updated_at                timestamptz   NOT NULL DEFAULT now(),
    PRIMARY KEY (trans_id, trans_date)                          -- must include the partition key
) PARTITION BY RANGE (trans_date);

-- One partition per month of the replay range (2021-01 .. 2027-12), plus a default partition
-- that catches anything outside it so a load never fails on a date; a test asserts it stays empty.
DO $$
DECLARE
    m date := DATE '2021-01-01';
BEGIN
    WHILE m < DATE '2028-01-01' LOOP
        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS gold.%I PARTITION OF gold.fact_transaction'
            ' FOR VALUES FROM (%L) TO (%L)',
            'fact_transaction_' || to_char(m, 'YYYY_MM'), m, (m + interval '1 month')::date);
        m := (m + interval '1 month')::date;
    END LOOP;
END
$$;
CREATE TABLE IF NOT EXISTS gold.fact_transaction_default
    PARTITION OF gold.fact_transaction DEFAULT;

CREATE INDEX IF NOT EXISTS fact_transaction_account_date_idx
    ON gold.fact_transaction (account_sk, date_sk);
CREATE INDEX IF NOT EXISTS fact_transaction_date_idx
    ON gold.fact_transaction (date_sk);

-- Semi-additive balances: sum across accounts on one day, never across days.
CREATE TABLE IF NOT EXISTS gold.fact_account_balance_daily (
    date_sk              integer       NOT NULL REFERENCES gold.dim_date,
    account_sk           bigint        NOT NULL REFERENCES gold.dim_account,
    balance_date         date          NOT NULL,
    closing_balance_czk  numeric(12,2) NOT NULL,
    closing_balance_aed  numeric(12,2) NOT NULL,
    credits_czk          numeric(14,2) NOT NULL DEFAULT 0,
    debits_czk           numeric(14,2) NOT NULL DEFAULT 0,
    transaction_count    integer       NOT NULL DEFAULT 0,
    is_carried           boolean       NOT NULL,                -- no transaction that day
    _run_id              bigint        NOT NULL,
    _updated_at          timestamptz   NOT NULL DEFAULT now(),
    PRIMARY KEY (account_sk, date_sk)
);
CREATE INDEX IF NOT EXISTS fact_account_balance_daily_date_idx
    ON gold.fact_account_balance_daily (date_sk);

CREATE TABLE IF NOT EXISTS gold.fact_loan (
    loan_id                bigint        PRIMARY KEY,
    account_sk             bigint        NOT NULL REFERENCES gold.dim_account,
    owner_client_sk        bigint        NOT NULL REFERENCES gold.dim_client,
    granted_date_sk        integer       NOT NULL REFERENCES gold.dim_date,
    maturity_date_sk       integer       NOT NULL REFERENCES gold.dim_date,
    first_payment_date_sk  integer       REFERENCES gold.dim_date,   -- null until it happens
    last_payment_date_sk   integer       REFERENCES gold.dim_date,
    finished_date_sk       integer       REFERENCES gold.dim_date,   -- set when status is A or B
    amount_czk             numeric(12,2) NOT NULL,
    amount_aed             numeric(12,2) NOT NULL,                   -- grant-date rate
    payment_czk            numeric(12,2) NOT NULL,
    payment_aed            numeric(12,2) NOT NULL,
    duration_months        smallint      NOT NULL,
    payments_made          smallint      NOT NULL DEFAULT 0,
    paid_to_date_czk       numeric(12,2) NOT NULL DEFAULT 0,
    status_code            char(1)       NOT NULL,
    status_en              text          NOT NULL,
    is_problem             boolean       NOT NULL,
    _run_id                bigint        NOT NULL,
    _updated_at            timestamptz   NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS gold.agg_account_month (
    account_sk             bigint        NOT NULL REFERENCES gold.dim_account,
    month_start            date          NOT NULL CHECK (extract(day FROM month_start) = 1),
    credits_aed            numeric(14,2) NOT NULL,
    debits_aed             numeric(14,2) NOT NULL,
    closing_balance_aed    numeric(12,2) NOT NULL,
    avg_daily_balance_aed  numeric(12,2) NOT NULL,
    transaction_count      integer       NOT NULL,
    _run_id                bigint        NOT NULL,
    _updated_at            timestamptz   NOT NULL DEFAULT now(),
    PRIMARY KEY (account_sk, month_start)
);

-- Incremental state for the facts build: the highest silver _run_id it has processed and the
-- replay clock it has extended the snapshots to.
CREATE TABLE IF NOT EXISTS gold.facts_state (
    target           text        PRIMARY KEY,
    silver_run_id    bigint      NOT NULL DEFAULT 0,
    snapshot_through date,
    last_gold_run_id bigint,
    updated_at       timestamptz NOT NULL DEFAULT now()
);
