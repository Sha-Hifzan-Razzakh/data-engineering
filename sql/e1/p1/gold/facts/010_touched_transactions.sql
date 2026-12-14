-- Transactions silver changed since the last facts build (inserted, updated or soft-deleted).
CREATE TEMP TABLE _tx_touched ON COMMIT DROP AS
SELECT t.trans_id, t.account_id, t.trans_date, t.is_deleted
FROM silver.transaction AS t
WHERE t._run_id > %(since)s
