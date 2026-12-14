DELETE FROM gold.agg_account_month AS m
USING gold.dim_account AS da, silver.account AS a
WHERE m.account_sk = da.account_sk AND a.account_id = da.account_id AND a.is_deleted
