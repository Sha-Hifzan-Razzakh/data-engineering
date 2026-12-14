-- Late-arriving dimension: a transaction or loan for an account gold has never seen gets an
-- inferred dim_account member now; dims later completes it in place with the same account_sk.
SELECT gold.ensure_inferred_account(x.account_id, %(run_id)s) AS account_sk
FROM (
    SELECT account_id FROM _tx_touched WHERE NOT is_deleted
    UNION
    SELECT account_id FROM silver.loan WHERE NOT is_deleted
) AS x
WHERE NOT EXISTS (SELECT 1 FROM gold.dim_account AS a WHERE a.account_id = x.account_id)
