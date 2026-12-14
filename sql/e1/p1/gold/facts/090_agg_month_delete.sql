-- agg_account_month is rebuilt for every month a snapshot rebuild touched, and for deleted accounts.
DELETE FROM gold.agg_account_month AS m
USING _snap_range AS r
WHERE m.account_sk = r.account_sk AND m.month_start >= date_trunc('month', r.from_date)::date
