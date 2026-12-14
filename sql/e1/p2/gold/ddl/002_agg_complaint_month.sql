-- gold.agg_complaint_month: complaints by counterparty, product and month. Idempotent.
CREATE TABLE IF NOT EXISTS gold.agg_complaint_month (
    counterparty_sk       bigint NOT NULL,
    product               text NOT NULL,
    month_start           date NOT NULL,
    complaint_count       integer NOT NULL,
    timely_pct            numeric(5, 2),
    disputed_count        integer NOT NULL,
    with_narrative_count  integer NOT NULL,
    _run_id               bigint NOT NULL,
    _updated_at           timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (counterparty_sk, product, month_start)
);
