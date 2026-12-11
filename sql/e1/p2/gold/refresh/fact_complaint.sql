-- Upsert complaints whose silver row changed after the last gold run.
-- Parameters: since_run_id (exclusive), run_id (this gold run).
-- counterparty_sk is left as it is on update: P5 owns it.
INSERT INTO gold.fact_complaint AS f (
    complaint_id, date_received_sk, date_sent_sk, days_to_send, product, sub_product, issue,
    sub_issue, company_name, state, submitted_via, company_response, timely_response,
    consumer_disputed, has_narrative, _source_run_id, _run_id, _updated_at
)
SELECT
    c.complaint_id,
    to_char(c.date_received, 'YYYYMMDD')::integer,
    to_char(c.date_sent_to_company, 'YYYYMMDD')::integer,
    (c.date_sent_to_company - c.date_received)::smallint,
    c.product, c.sub_product, c.issue, c.sub_issue, c.company_name, c.state, c.submitted_via,
    c.company_response, c.timely_response, c.consumer_disputed, c.has_narrative,
    c._run_id, %(run_id)s, now()
FROM silver.complaint AS c
WHERE c._run_id > %(since_run_id)s
  AND NOT c.is_deleted
ON CONFLICT (complaint_id) DO UPDATE SET
    date_received_sk  = EXCLUDED.date_received_sk,
    date_sent_sk      = EXCLUDED.date_sent_sk,
    days_to_send      = EXCLUDED.days_to_send,
    product           = EXCLUDED.product,
    sub_product       = EXCLUDED.sub_product,
    issue             = EXCLUDED.issue,
    sub_issue         = EXCLUDED.sub_issue,
    company_name      = EXCLUDED.company_name,
    state             = EXCLUDED.state,
    submitted_via     = EXCLUDED.submitted_via,
    company_response  = EXCLUDED.company_response,
    timely_response   = EXCLUDED.timely_response,
    consumer_disputed = EXCLUDED.consumer_disputed,
    has_narrative     = EXCLUDED.has_narrative,
    _source_run_id    = EXCLUDED._source_run_id,
    _run_id           = EXCLUDED._run_id,
    _updated_at       = now()
WHERE (f.date_received_sk, f.date_sent_sk, f.product, f.sub_product, f.issue, f.sub_issue,
       f.company_name, f.state, f.submitted_via, f.company_response, f.timely_response,
       f.consumer_disputed, f.has_narrative)
      IS DISTINCT FROM
      (EXCLUDED.date_received_sk, EXCLUDED.date_sent_sk, EXCLUDED.product, EXCLUDED.sub_product,
       EXCLUDED.issue, EXCLUDED.sub_issue, EXCLUDED.company_name, EXCLUDED.state,
       EXCLUDED.submitted_via, EXCLUDED.company_response, EXCLUDED.timely_response,
       EXCLUDED.consumer_disputed, EXCLUDED.has_narrative);
