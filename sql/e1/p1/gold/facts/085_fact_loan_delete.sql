DELETE FROM gold.fact_loan AS t
WHERE NOT EXISTS (
    SELECT 1 FROM silver.loan AS l WHERE l.loan_id = t.loan_id AND NOT l.is_deleted
)
