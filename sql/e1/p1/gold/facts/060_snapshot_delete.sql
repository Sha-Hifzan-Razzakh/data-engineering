DELETE FROM gold.fact_account_balance_daily AS f
USING _snap_range AS r
WHERE f.account_sk = r.account_sk AND f.balance_date >= r.from_date
