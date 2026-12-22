-- Which account-days the balance snapshot must (re)build: from the earliest touched transaction
-- date, or the day after the last snapshot row, or the opening date, up to the replay clock.
CREATE TEMP TABLE _snap_range ON COMMIT DROP AS
WITH touched AS (
    SELECT account_id, min(trans_date) AS first_touched
    FROM _tx_touched
    GROUP BY account_id
),
last_snap AS (
    SELECT account_sk, max(balance_date) AS last_day
    FROM gold.fact_account_balance_daily
    GROUP BY account_sk
)
SELECT ranged.account_id, ranged.account_sk, ranged.from_date
FROM (
    SELECT a.account_id,
           da.account_sk,
           greatest(
               a.opened_date,
               least(coalesce(t.first_touched, 'infinity'::date),
                     coalesce(ls.last_day + 1, a.opened_date))
           ) AS from_date
    FROM silver.account AS a
    JOIN gold.dim_account AS da ON da.account_id = a.account_id
    LEFT JOIN touched AS t ON t.account_id = a.account_id
    LEFT JOIN last_snap AS ls ON ls.account_sk = da.account_sk
    WHERE NOT a.is_deleted
) AS ranged
WHERE ranged.from_date <= %(clock)s::date
