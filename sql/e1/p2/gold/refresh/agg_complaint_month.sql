-- Recompute the month groups touched by fact rows this gold run wrote.
-- Parameters: run_id (this gold run). A complaint that moves to another product or month
-- leaves its old group stale until that group is touched again (full rebuild fixes it).
CREATE TEMP TABLE _touched_complaint_months ON COMMIT DROP AS
SELECT DISTINCT
    f.counterparty_sk,
    f.product,
    date_trunc('month', to_date(f.date_received_sk::text, 'YYYYMMDD'))::date AS month_start
FROM gold.fact_complaint AS f
WHERE f._run_id = %(run_id)s;

DELETE FROM gold.agg_complaint_month AS a
USING _touched_complaint_months AS t
WHERE a.counterparty_sk = t.counterparty_sk
  AND a.product = t.product
  AND a.month_start = t.month_start;

INSERT INTO gold.agg_complaint_month (
    counterparty_sk, product, month_start, complaint_count, timely_pct, disputed_count,
    with_narrative_count, _run_id, _updated_at
)
SELECT
    f.counterparty_sk,
    f.product,
    t.month_start,
    count(*)::integer,
    round(100.0 * count(*) FILTER (WHERE f.timely_response)
          / NULLIF(count(f.timely_response), 0), 2),
    count(*) FILTER (WHERE f.consumer_disputed)::integer,
    count(*) FILTER (WHERE f.has_narrative)::integer,
    %(run_id)s,
    now()
FROM gold.fact_complaint AS f
JOIN _touched_complaint_months AS t
  ON t.counterparty_sk = f.counterparty_sk
 AND t.product = f.product
 AND t.month_start = date_trunc('month', to_date(f.date_received_sk::text, 'YYYYMMDD'))::date
GROUP BY f.counterparty_sk, f.product, t.month_start;
