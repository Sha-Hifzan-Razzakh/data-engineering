-- Upsert bank quarters whose silver financials changed after the last gold run, plus the
-- following quarter of each changed row (its quarter-on-quarter change depends on it) and the
-- quarters of banks whose name changed. Parameters: since_run_id (exclusive), run_id.
-- counterparty_sk is left as it is on update: P5 owns it.
WITH touched AS (
    SELECT f.cert, f.quarter_end
    FROM silver.bank_financials AS f
    WHERE f._run_id > %(since_run_id)s AND NOT f.is_deleted
    UNION
    SELECT nxt.cert, nxt.quarter_end
    FROM silver.bank_financials AS f
    JOIN silver.bank_financials AS nxt
      ON nxt.cert = f.cert
     AND nxt.quarter_end = (date_trunc('quarter', f.quarter_end) + interval '6 months' - interval '1 day')::date
    WHERE f._run_id > %(since_run_id)s AND NOT nxt.is_deleted
    UNION
    SELECT f.cert, f.quarter_end
    FROM silver.bank_financials AS f
    JOIN silver.bank_institution AS i ON i.cert = f.cert
    WHERE i._run_id > %(since_run_id)s AND NOT f.is_deleted
),
rows_out AS (
    SELECT
        f.cert,
        to_char(f.quarter_end, 'YYYYMMDD')::integer AS quarter_end_date_sk,
        (extract(year FROM f.quarter_end)::int)::text || 'Q'
            || (extract(quarter FROM f.quarter_end)::int)::text AS quarter,
        COALESCE(i.name, 'FDIC cert ' || f.cert::text) AS bank_name,
        f.asset_usd AS assets_usd,
        round(f.asset_usd * 3.6725) AS assets_aed,
        f.deposits_usd,
        round(f.deposits_usd * 3.6725) AS deposits_aed,
        f.net_income_usd,
        round(f.net_income_usd * 3.6725) AS net_income_aed,
        CASE WHEN f.asset_usd > 0 THEN round(f.deposits_usd / f.asset_usd, 4) END
            AS deposits_to_assets,
        CASE WHEN prev.asset_usd > 0
             THEN round((f.asset_usd - prev.asset_usd) / prev.asset_usd * 100, 2) END
            AS assets_qoq_change_pct,
        f._run_id AS source_run_id
    FROM touched AS t
    JOIN silver.bank_financials AS f ON f.cert = t.cert AND f.quarter_end = t.quarter_end
    LEFT JOIN silver.bank_institution AS i ON i.cert = f.cert AND NOT i.is_deleted
    LEFT JOIN silver.bank_financials AS prev
      ON prev.cert = f.cert
     AND prev.quarter_end = (date_trunc('quarter', f.quarter_end) - interval '1 day')::date
     AND NOT prev.is_deleted
)
INSERT INTO gold.bank_quarter AS g (
    cert, quarter_end_date_sk, quarter, bank_name, assets_usd, assets_aed, deposits_usd,
    deposits_aed, net_income_usd, net_income_aed, deposits_to_assets, assets_qoq_change_pct,
    _source_run_id, _run_id, _updated_at
)
SELECT
    cert, quarter_end_date_sk, quarter, bank_name, assets_usd, assets_aed, deposits_usd,
    deposits_aed, net_income_usd, net_income_aed, deposits_to_assets, assets_qoq_change_pct,
    source_run_id, %(run_id)s, now()
FROM rows_out
ON CONFLICT (cert, quarter_end_date_sk) DO UPDATE SET
    quarter               = EXCLUDED.quarter,
    bank_name             = EXCLUDED.bank_name,
    assets_usd            = EXCLUDED.assets_usd,
    assets_aed            = EXCLUDED.assets_aed,
    deposits_usd          = EXCLUDED.deposits_usd,
    deposits_aed          = EXCLUDED.deposits_aed,
    net_income_usd        = EXCLUDED.net_income_usd,
    net_income_aed        = EXCLUDED.net_income_aed,
    deposits_to_assets    = EXCLUDED.deposits_to_assets,
    assets_qoq_change_pct = EXCLUDED.assets_qoq_change_pct,
    _source_run_id        = EXCLUDED._source_run_id,
    _run_id               = EXCLUDED._run_id,
    _updated_at           = now()
WHERE (g.quarter, g.bank_name, g.assets_usd, g.deposits_usd, g.net_income_usd,
       g.deposits_to_assets, g.assets_qoq_change_pct)
      IS DISTINCT FROM
      (EXCLUDED.quarter, EXCLUDED.bank_name, EXCLUDED.assets_usd, EXCLUDED.deposits_usd,
       EXCLUDED.net_income_usd, EXCLUDED.deposits_to_assets, EXCLUDED.assets_qoq_change_pct);
