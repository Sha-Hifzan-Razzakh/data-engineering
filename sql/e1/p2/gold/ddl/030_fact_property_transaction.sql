-- gold.fact_property_transaction: one row per DLD transaction (P2 columns tab). Idempotent.
CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS gold.fact_property_transaction (
    transaction_id      text PRIMARY KEY,
    is_hash_key         boolean NOT NULL DEFAULT false,  -- true when DLD gave no transaction_id
    instance_date_sk    integer NOT NULL,
    transaction_group   text NOT NULL,                   -- Sales, Mortgages, Gifts
    procedure_name      text,
    property_type       text,
    property_sub_type   text,
    property_usage      text,
    is_off_plan         boolean,
    area_id             integer,
    area_name           text,
    project_number      integer,
    developer_number    integer,                         -- via silver.dld_project
    developer_sk        bigint NOT NULL DEFAULT -1,      -- -1 until P5 resolves the developer
    size_sqm            numeric(14,2) NOT NULL,
    amount_aed          numeric(18,2) NOT NULL,
    amount_usd          numeric(18,2) NOT NULL,          -- amount_aed / 3.6725 (USD peg)
    aed_per_sqm         numeric(14,2) NOT NULL,          -- recomputed: amount over size
    _source_run_id      bigint NOT NULL,
    _run_id             bigint NOT NULL,
    _updated_at         timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS fact_property_transaction_date_idx
    ON gold.fact_property_transaction (instance_date_sk);
CREATE INDEX IF NOT EXISTS fact_property_transaction_area_idx
    ON gold.fact_property_transaction (area_name, instance_date_sk);
CREATE INDEX IF NOT EXISTS fact_property_transaction_run_idx
    ON gold.fact_property_transaction (_run_id);
