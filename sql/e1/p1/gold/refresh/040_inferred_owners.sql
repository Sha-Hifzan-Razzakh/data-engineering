-- Late-arriving clients: an account owner not yet in gold.dim_client gets an inferred member,
-- so dim_account can point at a real surrogate key instead of the unknown member.
SELECT gold.ensure_inferred_client(o.client_id, %(run_id)s) AS client_sk
FROM (
    SELECT DISTINCT d.client_id
    FROM silver.disposition AS d
    WHERE d.role = 'owner' AND NOT d.is_deleted
) AS o
WHERE NOT EXISTS (SELECT 1 FROM gold.dim_client AS c WHERE c.client_id = o.client_id)
