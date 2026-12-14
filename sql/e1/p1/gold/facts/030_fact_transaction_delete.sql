-- Remove facts for soft-deleted transactions, and old copies of a transaction whose date moved
-- (the date is the partition key, so the upsert below cannot move it).
DELETE FROM gold.fact_transaction AS f
USING _tx_touched AS t
WHERE f.trans_id = t.trans_id
  AND (t.is_deleted OR f.trans_date <> t.trans_date)
