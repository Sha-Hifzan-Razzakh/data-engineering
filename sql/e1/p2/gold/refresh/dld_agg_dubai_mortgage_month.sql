-- Recompute the (area, month) groups touched by this gold run: the groups of fact rows it
-- wrote, plus the groups those rows sat in before (_dld_old_groups, from the fact refresh).
-- Parameters: run_id (this gold run).
CREATE TEMP TABLE _dld_touched_groups ON COMMIT DROP AS
SELECT DISTINCT
    f.area_name,
    date_trunc('month', to_date(f.instance_date_sk::text, 'YYYYMMDD'))::date AS month_start
FROM gold.fact_property_transaction AS f
WHERE f._run_id = %(run_id)s
  AND f.area_name IS NOT NULL
UNION
SELECT area_name, month_start FROM _dld_old_groups;

DELETE FROM gold.agg_dubai_mortgage_month AS a
USING _dld_touched_groups AS g
WHERE a.area_name = g.area_name
  AND a.month_start = g.month_start;

INSERT INTO gold.agg_dubai_mortgage_month (
    area_name, month_start, mortgage_count, mortgage_value_aed, avg_mortgage_value_aed,
    sales_count, mortgage_to_sales_ratio, _run_id, _updated_at
)
SELECT
    g.area_name,
    g.month_start,
    m.mortgage_count,
    m.mortgage_value_aed,
    round(m.mortgage_value_aed / NULLIF(m.mortgage_count, 0), 2),
    m.sales_count,
    round(m.mortgage_count::numeric / NULLIF(m.sales_count, 0), 4),
    %(run_id)s,
    now()
FROM _dld_touched_groups AS g
CROSS JOIN LATERAL (
    SELECT
        count(*) FILTER (WHERE lower(f.transaction_group) = 'mortgages')::integer AS mortgage_count,
        COALESCE(sum(f.amount_aed) FILTER (WHERE lower(f.transaction_group) = 'mortgages'), 0)
            AS mortgage_value_aed,
        count(*) FILTER (WHERE lower(f.transaction_group) = 'sales')::integer AS sales_count,
        count(*) AS row_count
    FROM gold.fact_property_transaction AS f
    WHERE f.area_name = g.area_name
      AND f.instance_date_sk >= to_char(g.month_start, 'YYYYMMDD')::integer
      AND f.instance_date_sk <  to_char(g.month_start + interval '1 month', 'YYYYMMDD')::integer
) AS m
WHERE m.row_count > 0;
