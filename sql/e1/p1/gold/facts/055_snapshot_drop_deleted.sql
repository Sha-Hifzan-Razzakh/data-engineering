-- Accounts soft-deleted in silver leave the snapshot (and the monthly aggregate, below).
DELETE FROM gold.fact_account_balance_daily AS f
USING gold.dim_account AS da, silver.account AS a
WHERE f.account_sk = da.account_sk AND a.account_id = da.account_id AND a.is_deleted
