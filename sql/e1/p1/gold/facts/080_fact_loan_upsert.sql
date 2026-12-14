-- Accumulating snapshot: every loan, recomputed and upserted in place. Payments are the
-- account's loan-payment debits (k_symbol UVER) on or after the grant date. The replay switches
-- a finished loan's status on its maturity date, so that is its finished date.
WITH pay AS (
    SELECT l.loan_id,
           min(f.trans_date) AS first_day,
           max(f.trans_date) AS last_day,
           count(*) AS n,
           sum(f.amount_czk) AS paid
    FROM silver.loan AS l
    JOIN gold.dim_account AS a ON a.account_id = l.account_id
    JOIN gold.fact_transaction AS f
      ON f.account_sk = a.account_sk
     AND f.category = 'loan payment'
     AND f.direction = 'debit'
     AND f.trans_date >= l.granted_date
    WHERE NOT l.is_deleted
    GROUP BY l.loan_id
)
INSERT INTO gold.fact_loan AS t (
    loan_id, account_sk, owner_client_sk, granted_date_sk, maturity_date_sk,
    first_payment_date_sk, last_payment_date_sk, finished_date_sk,
    amount_czk, amount_aed, payment_czk, payment_aed, duration_months,
    payments_made, paid_to_date_czk, status_code, status_en, is_problem, _run_id, _updated_at
)
SELECT
    l.loan_id,
    a.account_sk,
    a.owner_client_sk,
    to_char(l.granted_date, 'YYYYMMDD')::integer,
    to_char(l.maturity_date, 'YYYYMMDD')::integer,
    to_char(p.first_day, 'YYYYMMDD')::integer,
    to_char(p.last_day, 'YYYYMMDD')::integer,
    CASE WHEN l.is_finished THEN to_char(l.maturity_date, 'YYYYMMDD')::integer END,
    l.amount_czk,
    round(l.amount_czk * r.aed_per_unit, 2),
    l.payment_czk,
    round(l.payment_czk * r.aed_per_unit, 2),
    l.duration_months,
    coalesce(p.n, 0),
    coalesce(p.paid, 0),
    l.status_code,
    l.status_en,
    l.is_problem,
    %(run_id)s,
    now()
FROM silver.loan AS l
JOIN gold.dim_account AS a ON a.account_id = l.account_id
JOIN silver.fx_rate_daily AS r ON r.currency = 'CZK' AND r.rate_date = l.granted_date
LEFT JOIN pay AS p ON p.loan_id = l.loan_id
WHERE NOT l.is_deleted
ON CONFLICT (loan_id) DO UPDATE SET
    account_sk = EXCLUDED.account_sk,
    owner_client_sk = EXCLUDED.owner_client_sk,
    granted_date_sk = EXCLUDED.granted_date_sk,
    maturity_date_sk = EXCLUDED.maturity_date_sk,
    first_payment_date_sk = EXCLUDED.first_payment_date_sk,
    last_payment_date_sk = EXCLUDED.last_payment_date_sk,
    finished_date_sk = EXCLUDED.finished_date_sk,
    amount_czk = EXCLUDED.amount_czk,
    amount_aed = EXCLUDED.amount_aed,
    payment_czk = EXCLUDED.payment_czk,
    payment_aed = EXCLUDED.payment_aed,
    duration_months = EXCLUDED.duration_months,
    payments_made = EXCLUDED.payments_made,
    paid_to_date_czk = EXCLUDED.paid_to_date_czk,
    status_code = EXCLUDED.status_code,
    status_en = EXCLUDED.status_en,
    is_problem = EXCLUDED.is_problem,
    _run_id = EXCLUDED._run_id,
    _updated_at = now()
WHERE (t.account_sk, t.owner_client_sk, t.granted_date_sk, t.maturity_date_sk,
       t.first_payment_date_sk, t.last_payment_date_sk, t.finished_date_sk, t.amount_czk,
       t.amount_aed, t.payment_czk, t.payment_aed, t.duration_months, t.payments_made,
       t.paid_to_date_czk, t.status_code, t.status_en, t.is_problem)
      IS DISTINCT FROM
      (EXCLUDED.account_sk, EXCLUDED.owner_client_sk, EXCLUDED.granted_date_sk,
       EXCLUDED.maturity_date_sk, EXCLUDED.first_payment_date_sk, EXCLUDED.last_payment_date_sk,
       EXCLUDED.finished_date_sk, EXCLUDED.amount_czk, EXCLUDED.amount_aed, EXCLUDED.payment_czk,
       EXCLUDED.payment_aed, EXCLUDED.duration_months, EXCLUDED.payments_made,
       EXCLUDED.paid_to_date_czk, EXCLUDED.status_code, EXCLUDED.status_en, EXCLUDED.is_problem)
