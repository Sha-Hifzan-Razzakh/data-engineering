-- gold.dim_district, SCD Type 1 from silver.district. Unchanged rows are not touched.
INSERT INTO gold.dim_district AS t (
    district_id, name, region, inhabitants, urban_ratio_pct, avg_salary_czk,
    unemployment_rate_96, crimes_96_per_1000, entrepreneurs_per_1000, _run_id, _updated_at
)
SELECT
    s.district_id, s.name, s.region, s.inhabitants, s.urban_ratio_pct, s.avg_salary_czk,
    s.unemployment_rate_96,
    round(s.crimes_96 * 1000.0 / nullif(s.inhabitants, 0), 2),
    s.entrepreneurs_per_1000,
    %(run_id)s,
    now()
FROM silver.district AS s
WHERE NOT s.is_deleted
ON CONFLICT (district_id) DO UPDATE SET
    name = EXCLUDED.name,
    region = EXCLUDED.region,
    inhabitants = EXCLUDED.inhabitants,
    urban_ratio_pct = EXCLUDED.urban_ratio_pct,
    avg_salary_czk = EXCLUDED.avg_salary_czk,
    unemployment_rate_96 = EXCLUDED.unemployment_rate_96,
    crimes_96_per_1000 = EXCLUDED.crimes_96_per_1000,
    entrepreneurs_per_1000 = EXCLUDED.entrepreneurs_per_1000,
    _run_id = EXCLUDED._run_id,
    _updated_at = now()
WHERE (t.name, t.region, t.inhabitants, t.urban_ratio_pct, t.avg_salary_czk,
       t.unemployment_rate_96, t.crimes_96_per_1000, t.entrepreneurs_per_1000)
      IS DISTINCT FROM
      (EXCLUDED.name, EXCLUDED.region, EXCLUDED.inhabitants, EXCLUDED.urban_ratio_pct,
       EXCLUDED.avg_salary_czk, EXCLUDED.unemployment_rate_96, EXCLUDED.crimes_96_per_1000,
       EXCLUDED.entrepreneurs_per_1000)
RETURNING (xmax = 0) AS inserted
