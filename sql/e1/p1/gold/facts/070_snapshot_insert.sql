-- Periodic snapshot: one row per account per day from from_date to the replay clock. The closing
-- balance is the balance after the day's last transaction (highest trans_id, as the replay
-- keeps src.account.current_balance); days without a transaction carry the previous balance.
INSERT INTO gold.fact_account_balance_daily (
    date_sk, account_sk, balance_date, closing_balance_czk, closing_balance_aed,
    credits_czk, debits_czk, transaction_count, is_carried, _run_id, _updated_at
)
WITH days AS (
    SELECT r.account_sk, g::date AS d
    FROM _snap_range AS r
    CROSS JOIN LATERAL generate_series(r.from_date, %(clock)s::date, interval '1 day') AS g
),
daily AS (
    SELECT f.account_sk,
           f.trans_date AS d,
           coalesce(sum(f.amount_czk) FILTER (WHERE f.direction = 'credit'), 0) AS credits,
           coalesce(sum(f.amount_czk) FILTER (WHERE f.direction = 'debit'), 0) AS debits,
           count(*) AS n,
           (array_agg(f.balance_czk ORDER BY f.trans_id DESC))[1] AS closing
    FROM gold.fact_transaction AS f
    JOIN _snap_range AS r ON r.account_sk = f.account_sk
    WHERE f.trans_date >= r.from_date AND f.trans_date <= %(clock)s::date
    GROUP BY f.account_sk, f.trans_date
),
opening AS (
    SELECT r.account_sk,
           (SELECT f.balance_czk
            FROM gold.fact_transaction AS f
            WHERE f.account_sk = r.account_sk AND f.trans_date < r.from_date
            ORDER BY f.trans_date DESC, f.trans_id DESC
            LIMIT 1) AS balance
    FROM _snap_range AS r
),
joined AS (
    SELECT d.account_sk, d.d, dl.credits, dl.debits, dl.n, dl.closing,
           count(dl.closing) OVER (PARTITION BY d.account_sk ORDER BY d.d) AS grp
    FROM days AS d
    LEFT JOIN daily AS dl ON dl.account_sk = d.account_sk AND dl.d = d.d
),
filled AS (
    SELECT j.account_sk, j.d, j.credits, j.debits, j.n, j.closing,
           coalesce(first_value(j.closing) OVER (PARTITION BY j.account_sk, j.grp ORDER BY j.d),
                    o.balance, 0) AS closing_filled
    FROM joined AS j
    JOIN opening AS o ON o.account_sk = j.account_sk
)
SELECT to_char(fl.d, 'YYYYMMDD')::integer,
       fl.account_sk,
       fl.d,
       fl.closing_filled,
       round(fl.closing_filled * r.aed_per_unit, 2),
       coalesce(fl.credits, 0),
       coalesce(fl.debits, 0),
       coalesce(fl.n, 0),
       fl.n IS NULL,
       %(run_id)s,
       now()
FROM filled AS fl
JOIN silver.fx_rate_daily AS r ON r.currency = 'CZK' AND r.rate_date = fl.d
