-- gold.fact_transaction for touched transactions: dimension keys, AED at the transaction-date
-- CZK rate, client age on the day. Unchanged rows are left alone, so a rerun writes nothing.
INSERT INTO gold.fact_transaction AS f (
    trans_id, trans_date, date_sk, account_sk, owner_client_sk, district_sk,
    direction, operation, category, counterparty_bank,
    amount_czk, signed_amount_czk, amount_aed, signed_amount_aed, balance_czk, balance_aed,
    rate_carried_forward, client_age_at_transaction, _run_id, _updated_at
)
SELECT
    s.trans_id,
    s.trans_date,
    to_char(s.trans_date, 'YYYYMMDD')::integer,
    a.account_sk,
    a.owner_client_sk,
    a.district_sk,
    s.direction,
    s.operation_en,
    s.category_en,
    s.counterparty_bank,
    s.amount_czk,
    s.signed_amount_czk,
    round(s.amount_czk * r.aed_per_unit, 2),
    round(s.signed_amount_czk * r.aed_per_unit, 2),
    s.balance_czk,
    round(s.balance_czk * r.aed_per_unit, 2),
    r.rate_carried_forward,
    CASE WHEN c.birth_date IS NOT NULL
         THEN extract(year FROM age(s.trans_date, c.birth_date))::smallint END,
    %(run_id)s,
    now()
FROM silver.transaction AS s
JOIN _tx_touched AS t ON t.trans_id = s.trans_id AND NOT t.is_deleted
JOIN gold.dim_account AS a ON a.account_id = s.account_id
JOIN silver.fx_rate_daily AS r ON r.currency = 'CZK' AND r.rate_date = s.trans_date
LEFT JOIN gold.dim_client AS c ON c.client_sk = a.owner_client_sk AND c.client_sk > 0
ON CONFLICT (trans_id, trans_date) DO UPDATE SET
    date_sk = EXCLUDED.date_sk,
    account_sk = EXCLUDED.account_sk,
    owner_client_sk = EXCLUDED.owner_client_sk,
    district_sk = EXCLUDED.district_sk,
    direction = EXCLUDED.direction,
    operation = EXCLUDED.operation,
    category = EXCLUDED.category,
    counterparty_bank = EXCLUDED.counterparty_bank,
    amount_czk = EXCLUDED.amount_czk,
    signed_amount_czk = EXCLUDED.signed_amount_czk,
    amount_aed = EXCLUDED.amount_aed,
    signed_amount_aed = EXCLUDED.signed_amount_aed,
    balance_czk = EXCLUDED.balance_czk,
    balance_aed = EXCLUDED.balance_aed,
    rate_carried_forward = EXCLUDED.rate_carried_forward,
    client_age_at_transaction = EXCLUDED.client_age_at_transaction,
    _run_id = EXCLUDED._run_id,
    _updated_at = now()
WHERE (f.date_sk, f.account_sk, f.owner_client_sk, f.district_sk, f.direction, f.operation,
       f.category, f.counterparty_bank, f.amount_czk, f.signed_amount_czk, f.amount_aed,
       f.signed_amount_aed, f.balance_czk, f.balance_aed, f.rate_carried_forward,
       f.client_age_at_transaction)
      IS DISTINCT FROM
      (EXCLUDED.date_sk, EXCLUDED.account_sk, EXCLUDED.owner_client_sk, EXCLUDED.district_sk,
       EXCLUDED.direction, EXCLUDED.operation, EXCLUDED.category, EXCLUDED.counterparty_bank,
       EXCLUDED.amount_czk, EXCLUDED.signed_amount_czk, EXCLUDED.amount_aed,
       EXCLUDED.signed_amount_aed, EXCLUDED.balance_czk, EXCLUDED.balance_aed,
       EXCLUDED.rate_carried_forward, EXCLUDED.client_age_at_transaction)
