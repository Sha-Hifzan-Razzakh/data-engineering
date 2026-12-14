-- One row per account and month: credits and debits in AED from the transaction fact (each at
-- its own day's rate), the closing balance on the month's last snapshot day, and the mean of
-- the month's daily closing balances.
INSERT INTO gold.agg_account_month (
    account_sk, month_start, credits_aed, debits_aed, closing_balance_aed,
    avg_daily_balance_aed, transaction_count, _run_id, _updated_at
)
WITH months AS (
    SELECT s.account_sk,
           date_trunc('month', s.balance_date)::date AS month_start,
           (array_agg(s.closing_balance_aed ORDER BY s.balance_date DESC))[1] AS closing,
           round(avg(s.closing_balance_aed), 2) AS avg_daily,
           sum(s.transaction_count) AS n
    FROM gold.fact_account_balance_daily AS s
    JOIN _snap_range AS r ON r.account_sk = s.account_sk
    WHERE s.balance_date >= date_trunc('month', r.from_date)::date
    GROUP BY s.account_sk, date_trunc('month', s.balance_date)::date
),
money AS (
    SELECT f.account_sk,
           date_trunc('month', f.trans_date)::date AS month_start,
           coalesce(sum(f.amount_aed) FILTER (WHERE f.direction = 'credit'), 0) AS credits,
           coalesce(sum(f.amount_aed) FILTER (WHERE f.direction = 'debit'), 0) AS debits
    FROM gold.fact_transaction AS f
    JOIN _snap_range AS r ON r.account_sk = f.account_sk
    WHERE f.trans_date >= date_trunc('month', r.from_date)::date
      AND f.trans_date <= %(clock)s::date
    GROUP BY f.account_sk, date_trunc('month', f.trans_date)::date
)
SELECT m.account_sk, m.month_start,
       coalesce(mo.credits, 0), coalesce(mo.debits, 0),
       m.closing, m.avg_daily, m.n,
       %(run_id)s, now()
FROM months AS m
LEFT JOIN money AS mo ON mo.account_sk = m.account_sk AND mo.month_start = m.month_start
