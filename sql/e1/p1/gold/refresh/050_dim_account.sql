-- gold.dim_account, SCD Type 1 from silver.account plus disposition, card and loan.
-- An inferred member is completed in place (same account_sk, is_inferred = false).
WITH owner AS (
    SELECT DISTINCT ON (d.account_id) d.account_id, d.client_id
    FROM silver.disposition AS d
    WHERE d.role = 'owner' AND NOT d.is_deleted
    ORDER BY d.account_id, d.disp_id
),
authorised AS (
    SELECT d.account_id, count(*)::smallint AS n
    FROM silver.disposition AS d
    WHERE d.role = 'authorised user' AND NOT d.is_deleted
    GROUP BY d.account_id
),
best_card AS (
    SELECT d.account_id,
           max(CASE c.card_type WHEN 'gold' THEN 3 WHEN 'classic' THEN 2 WHEN 'junior' THEN 1 END)
               AS card_rank
    FROM silver.card AS c
    JOIN silver.disposition AS d ON d.disp_id = c.disp_id AND NOT d.is_deleted
    WHERE NOT c.is_deleted
    GROUP BY d.account_id
),
loans AS (
    SELECT DISTINCT l.account_id FROM silver.loan AS l WHERE NOT l.is_deleted
)
INSERT INTO gold.dim_account AS t (
    account_id, statement_frequency, opened_date, district_sk, owner_client_sk,
    authorised_user_count, card_type, has_loan, is_inferred, _run_id, _updated_at
)
SELECT
    a.account_id,
    a.statement_frequency,
    a.opened_date,
    coalesce(dd.district_sk, -1),
    coalesce(dc.client_sk, -1),
    coalesce(au.n, 0),
    CASE bc.card_rank WHEN 3 THEN 'gold' WHEN 2 THEN 'classic' WHEN 1 THEN 'junior' END,
    lo.account_id IS NOT NULL,
    false,
    %(run_id)s,
    now()
FROM silver.account AS a
LEFT JOIN gold.dim_district AS dd ON dd.district_id = a.district_id
LEFT JOIN owner AS o ON o.account_id = a.account_id
LEFT JOIN gold.dim_client AS dc ON dc.client_id = o.client_id
LEFT JOIN authorised AS au ON au.account_id = a.account_id
LEFT JOIN best_card AS bc ON bc.account_id = a.account_id
LEFT JOIN loans AS lo ON lo.account_id = a.account_id
WHERE NOT a.is_deleted
ON CONFLICT (account_id) DO UPDATE SET
    statement_frequency = EXCLUDED.statement_frequency,
    opened_date = EXCLUDED.opened_date,
    district_sk = EXCLUDED.district_sk,
    owner_client_sk = EXCLUDED.owner_client_sk,
    authorised_user_count = EXCLUDED.authorised_user_count,
    card_type = EXCLUDED.card_type,
    has_loan = EXCLUDED.has_loan,
    is_inferred = false,
    _run_id = EXCLUDED._run_id,
    _updated_at = now()
WHERE (t.statement_frequency, t.opened_date, t.district_sk, t.owner_client_sk,
       t.authorised_user_count, t.card_type, t.has_loan, t.is_inferred)
      IS DISTINCT FROM
      (EXCLUDED.statement_frequency, EXCLUDED.opened_date, EXCLUDED.district_sk,
       EXCLUDED.owner_client_sk, EXCLUDED.authorised_user_count, EXCLUDED.card_type,
       EXCLUDED.has_loan, false)
RETURNING (xmax = 0) AS inserted
