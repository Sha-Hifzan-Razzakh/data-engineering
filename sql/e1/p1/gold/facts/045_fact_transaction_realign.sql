-- Keep owner and district on existing facts in line with dim_account (SCD Type 1): an inferred
-- account completed later, or an owner change, updates facts that were not touched this run.
UPDATE gold.fact_transaction AS f
SET owner_client_sk = a.owner_client_sk,
    district_sk = a.district_sk,
    _run_id = %(run_id)s,
    _updated_at = now()
FROM gold.dim_account AS a
WHERE a.account_sk = f.account_sk
  AND (f.owner_client_sk, f.district_sk) IS DISTINCT FROM (a.owner_client_sk, a.district_sk)
