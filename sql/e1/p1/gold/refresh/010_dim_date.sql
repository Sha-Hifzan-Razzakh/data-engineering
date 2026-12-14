-- gold.dim_date for every day in [start, end]. Only is_ecb_working_day can change on a rerun.
INSERT INTO gold.dim_date AS t (
    date_sk, date, day_of_week, day_name, month_name, iso_week, month, quarter, year,
    is_weekend, is_month_end, is_ecb_working_day, _run_id, _updated_at
)
SELECT
    to_char(x.d, 'YYYYMMDD')::integer,
    x.d,
    extract(isodow FROM x.d)::smallint,
    trim(to_char(x.d, 'Day')),
    trim(to_char(x.d, 'Month')),
    extract(week FROM x.d)::smallint,
    extract(month FROM x.d)::smallint,
    extract(quarter FROM x.d)::smallint,
    extract(year FROM x.d)::smallint,
    extract(isodow FROM x.d) IN (6, 7),
    x.d = (date_trunc('month', x.d) + interval '1 month - 1 day')::date,
    coalesce(fx.ecb_day, false),
    %(run_id)s,
    now()
FROM generate_series(%(start)s::date, %(end)s::date, interval '1 day') AS g(day)
CROSS JOIN LATERAL (SELECT g.day::date AS d) AS x
LEFT JOIN LATERAL (
    SELECT NOT f.rate_carried_forward AS ecb_day
    FROM silver.fx_rate_daily AS f
    WHERE f.currency = 'USD' AND f.rate_date = x.d
) AS fx ON true
ON CONFLICT (date_sk) DO UPDATE SET
    is_ecb_working_day = EXCLUDED.is_ecb_working_day,
    _run_id = EXCLUDED._run_id,
    _updated_at = now()
WHERE t.is_ecb_working_day IS DISTINCT FROM EXCLUDED.is_ecb_working_day
RETURNING (xmax = 0) AS inserted
