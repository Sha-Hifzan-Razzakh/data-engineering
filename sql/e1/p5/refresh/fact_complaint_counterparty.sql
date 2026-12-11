-- Link CFPB complaints to golden records (E1-PR-34). P2 owns gold.fact_complaint and leaves
-- counterparty_sk alone on update; P5 sets it here. Run only when gold.fact_complaint exists
-- (e1/p5/golden.py checks first).
--
-- A complaint points at the dim_counterparty version that was valid on its received date
-- (company name -> silver.counterparty_xref 'cfpb' -> counterparty_id). Complaints received
-- before a counterparty's first version point at that first version. Unmatched companies
-- point at the unknown member -1.
WITH target AS (
    SELECT
        f.complaint_id,
        coalesce(
            (SELECT d.counterparty_sk
               FROM gold.dim_counterparty d
              WHERE d.counterparty_id = x.counterparty_id
                AND d.counterparty_sk > 0
                AND to_date(f.date_received_sk::text, 'YYYYMMDD') >= d.valid_from
                AND to_date(f.date_received_sk::text, 'YYYYMMDD') < d.valid_to
              LIMIT 1),
            (SELECT d.counterparty_sk
               FROM gold.dim_counterparty d
              WHERE d.counterparty_id = x.counterparty_id
                AND d.counterparty_sk > 0
              ORDER BY d.version
              LIMIT 1),
            -1
        ) AS counterparty_sk
    FROM gold.fact_complaint f
    LEFT JOIN silver.counterparty_xref x
           ON x.source = 'cfpb' AND x.source_key = f.company_name
)
UPDATE gold.fact_complaint f
   SET counterparty_sk = t.counterparty_sk,
       _updated_at = now()
  FROM target t
 WHERE t.complaint_id = f.complaint_id
   AND f.counterparty_sk IS DISTINCT FROM t.counterparty_sk;

-- Complaints rolled up to the counterparty that carries them on today: the complaint's own
-- counterparty, or the end of its successor chain (gold.v_counterparty_rollup).
CREATE OR REPLACE VIEW gold.v_complaint_counterparty AS
SELECT
    f.complaint_id,
    f.date_received_sk,
    f.product,
    f.company_name,
    f.counterparty_sk,
    d.counterparty_id,
    d.legal_name                             AS legal_name_at_complaint,
    coalesce(r.rollup_counterparty_id, d.counterparty_id) AS rollup_counterparty_id,
    coalesce(r.hops, 0)                      AS successor_hops
FROM gold.fact_complaint f
JOIN gold.dim_counterparty d ON d.counterparty_sk = f.counterparty_sk
LEFT JOIN gold.v_counterparty_rollup r ON r.counterparty_id = d.counterparty_id;
