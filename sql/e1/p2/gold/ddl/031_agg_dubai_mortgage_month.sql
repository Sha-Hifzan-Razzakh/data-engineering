-- gold.agg_dubai_mortgage_month: mortgages and sales per area and month (P2 columns tab).
CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS gold.agg_dubai_mortgage_month (
    area_name                text NOT NULL,
    month_start              date NOT NULL,
    mortgage_count           integer NOT NULL,
    mortgage_value_aed       numeric(18,2) NOT NULL,
    avg_mortgage_value_aed   numeric(18,2),
    sales_count              integer NOT NULL,
    mortgage_to_sales_ratio  numeric(8,4),               -- NULL when the month has no sales
    _run_id                  bigint NOT NULL,
    _updated_at              timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (area_name, month_start)
);
