-- Upsert DLD transactions whose silver row changed after the last gold run.
-- Parameters: since_run_id (exclusive), run_id (this gold run).
-- The (area, month) groups the changed rows sat in BEFORE this run are kept in a temp table,
-- so the aggregate refresh recomputes both the old and the new group of a row that moved.
-- developer_sk is left as it is on update: P5 owns it.
CREATE TEMP TABLE _dld_old_groups ON COMMIT DROP AS
SELECT DISTINCT
    f.area_name,
    date_trunc('month', to_date(f.instance_date_sk::text, 'YYYYMMDD'))::date AS month_start
FROM gold.fact_property_transaction AS f
JOIN silver.property_transaction AS t ON t.transaction_id = f.transaction_id
WHERE t._run_id > %(since_run_id)s
  AND f.area_name IS NOT NULL;

INSERT INTO gold.fact_property_transaction AS f (
    transaction_id, is_hash_key, instance_date_sk, transaction_group, procedure_name,
    property_type, property_sub_type, property_usage, is_off_plan, area_id, area_name,
    project_number, developer_number, size_sqm, amount_aed, amount_usd, aed_per_sqm,
    _source_run_id, _run_id, _updated_at
)
SELECT
    t.transaction_id,
    t.is_hash_key,
    to_char(t.instance_date, 'YYYYMMDD')::integer,
    t.transaction_group,
    t.procedure_name,
    t.property_type,
    t.property_sub_type,
    t.property_usage,
    t.is_off_plan,
    t.area_id,
    t.area_name,
    t.project_number,
    p.developer_number,
    t.size_sqm,
    t.amount_aed,
    round(t.amount_aed / 3.6725, 2),
    round(t.amount_aed / t.size_sqm, 2),
    t._run_id,
    %(run_id)s,
    now()
FROM silver.property_transaction AS t
LEFT JOIN silver.dld_project AS p
       ON p.project_number = t.project_number AND NOT p.is_deleted
WHERE t._run_id > %(since_run_id)s
  AND NOT t.is_deleted
ON CONFLICT (transaction_id) DO UPDATE SET
    is_hash_key       = EXCLUDED.is_hash_key,
    instance_date_sk  = EXCLUDED.instance_date_sk,
    transaction_group = EXCLUDED.transaction_group,
    procedure_name    = EXCLUDED.procedure_name,
    property_type     = EXCLUDED.property_type,
    property_sub_type = EXCLUDED.property_sub_type,
    property_usage    = EXCLUDED.property_usage,
    is_off_plan       = EXCLUDED.is_off_plan,
    area_id           = EXCLUDED.area_id,
    area_name         = EXCLUDED.area_name,
    project_number    = EXCLUDED.project_number,
    developer_number  = EXCLUDED.developer_number,
    size_sqm          = EXCLUDED.size_sqm,
    amount_aed        = EXCLUDED.amount_aed,
    amount_usd        = EXCLUDED.amount_usd,
    aed_per_sqm       = EXCLUDED.aed_per_sqm,
    _source_run_id    = EXCLUDED._source_run_id,
    _run_id           = EXCLUDED._run_id,
    _updated_at       = now()
WHERE (f.is_hash_key, f.instance_date_sk, f.transaction_group, f.procedure_name, f.property_type,
       f.property_sub_type, f.property_usage, f.is_off_plan, f.area_id, f.area_name,
       f.project_number, f.developer_number, f.size_sqm, f.amount_aed)
      IS DISTINCT FROM
      (EXCLUDED.is_hash_key, EXCLUDED.instance_date_sk, EXCLUDED.transaction_group,
       EXCLUDED.procedure_name, EXCLUDED.property_type, EXCLUDED.property_sub_type,
       EXCLUDED.property_usage, EXCLUDED.is_off_plan, EXCLUDED.area_id, EXCLUDED.area_name,
       EXCLUDED.project_number, EXCLUDED.developer_number, EXCLUDED.size_sqm,
       EXCLUDED.amount_aed);
