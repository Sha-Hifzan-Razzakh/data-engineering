-- gold.dim_client, SCD Type 1 from silver.client. An inferred member is completed in place
-- (same client_sk, is_inferred = false). age_band is computed as of the replay clock.
INSERT INTO gold.dim_client AS t (
    client_id, birth_date, birth_year, gender, age_band, district_sk, is_inferred,
    _run_id, _updated_at
)
SELECT
    s.client_id,
    s.birth_date,
    extract(year FROM s.birth_date)::smallint,
    s.gender,
    gold.age_band(s.birth_date, %(as_of)s::date),
    coalesce(d.district_sk, -1),
    false,
    %(run_id)s,
    now()
FROM silver.client AS s
LEFT JOIN gold.dim_district AS d ON d.district_id = s.district_id
WHERE NOT s.is_deleted
ON CONFLICT (client_id) DO UPDATE SET
    birth_date = EXCLUDED.birth_date,
    birth_year = EXCLUDED.birth_year,
    gender = EXCLUDED.gender,
    age_band = EXCLUDED.age_band,
    district_sk = EXCLUDED.district_sk,
    is_inferred = false,
    _run_id = EXCLUDED._run_id,
    _updated_at = now()
WHERE (t.birth_date, t.birth_year, t.gender, t.age_band, t.district_sk, t.is_inferred)
      IS DISTINCT FROM
      (EXCLUDED.birth_date, EXCLUDED.birth_year, EXCLUDED.gender, EXCLUDED.age_band,
       EXCLUDED.district_sk, false)
RETURNING (xmax = 0) AS inserted
