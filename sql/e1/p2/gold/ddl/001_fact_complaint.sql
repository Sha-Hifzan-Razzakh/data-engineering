-- gold.fact_complaint: one row per CFPB complaint (P2 columns tab). Idempotent.
CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS gold.fact_complaint (
    complaint_id       bigint PRIMARY KEY,
    date_received_sk   integer NOT NULL,
    date_sent_sk       integer,
    days_to_send       smallint,
    product            text NOT NULL,
    sub_product        text,
    issue              text NOT NULL,
    sub_issue          text,
    company_name       text NOT NULL,
    counterparty_sk    bigint NOT NULL DEFAULT -1,   -- -1 until P5 matches the company
    state              char(2),
    submitted_via      text NOT NULL,
    company_response   text,
    timely_response    boolean,
    consumer_disputed  boolean,
    has_narrative      boolean NOT NULL,
    _source_run_id     bigint NOT NULL,              -- silver _run_id this row was built from
    _run_id            bigint NOT NULL,              -- gold run that last wrote the row
    _updated_at        timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS fact_complaint_received_idx ON gold.fact_complaint (date_received_sk);
CREATE INDEX IF NOT EXISTS fact_complaint_run_idx ON gold.fact_complaint (_run_id);
