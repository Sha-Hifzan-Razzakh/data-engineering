"""SQL for gold.agg_customer_segment (P6 columns tab), for Postgres and Databricks.

One row per month, region, age band, gender, product mix and balance band, built from
agg_account_month, dim_account, dim_client, dim_district and fact_loan. Suppression (G03):

1. Primary: a cell with fewer than 10 clients has every measure set to null.
2. Secondary: within one month and region, if exactly one cell is primary-suppressed, the
   next-smallest cell is suppressed too, so the hidden value can't be derived from the
   region total.
3. Region totals are computed from unsuppressed cells only.

Postgres gets a materialised view (BI aggregate, refreshed after each gold load); Databricks
gets a CREATE OR REPLACE TABLE. Both files are generated: ``python -m e1.serving.segments``
writes them, ``--check`` fails when they are stale.
"""

from __future__ import annotations

import argparse
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

Dialect = Literal["postgres", "databricks"]

MIN_CLIENTS = 10
TABLE = "agg_customer_segment"
KEY_COLUMNS: tuple[str, ...] = (
    "snapshot_month",
    "region",
    "age_band",
    "gender",
    "product_mix",
    "balance_band_aed",
)
MEASURES: tuple[str, ...] = (
    "client_count",
    "account_count",
    "total_balance_aed",
    "avg_balance_aed",
    "credits_aed",
    "debits_aed",
    "problem_loan_count",
)
AGE_BANDS: tuple[tuple[int | None, str], ...] = (
    (25, "under 25"),
    (35, "25-34"),
    (45, "35-44"),
    (55, "45-54"),
    (65, "55-64"),
    (None, "65 and over"),
)
BALANCE_BANDS: tuple[tuple[int | None, str], ...] = (
    (0, "below 0"),
    (5_000, "0-5k"),
    (20_000, "5k-20k"),
    (50_000, "20k-50k"),
    (None, "50k and over"),
)
PRODUCT_MIX: tuple[str, ...] = ("none", "card", "loan", "card and loan")

ROOT = Path(__file__).resolve().parents[2]
POSTGRES_FILE = ROOT / "sql" / "gold" / f"{TABLE}.sql"
DATABRICKS_FILE = ROOT / "sql" / "gold" / f"{TABLE}.databricks.sql"


@dataclass(frozen=True)
class _Fns:
    month_end: str
    age: str
    date_sk: str
    dec16: str
    dec12: str
    run_id: str
    now: str


def _fns(dialect: Dialect) -> _Fns:
    if dialect == "postgres":
        return _Fns(
            month_end="(m.month_start + INTERVAL '1 month - 1 day')::date",
            age="CAST(EXTRACT(YEAR FROM age(am.month_end, am.birth_date)) AS integer)",
            date_sk="CAST(to_char({x}, 'YYYYMMDD') AS integer)",
            dec16="NUMERIC(16,2)",
            dec12="NUMERIC(12,2)",
            run_id="CAST(0 AS bigint)",
            now="now()",
        )
    return _Fns(
        month_end="last_day(m.month_start)",
        age="CAST(FLOOR(months_between(am.month_end, am.birth_date) / 12) AS INT)",
        date_sk="CAST(date_format({x}, 'yyyyMMdd') AS INT)",
        dec16="DECIMAL(16,2)",
        dec12="DECIMAL(12,2)",
        run_id="CAST(:run_id AS BIGINT)",
        now="current_timestamp()",
    )


def _band(expr: str, bands: tuple[tuple[int | None, str], ...]) -> str:
    whens = [f"WHEN {expr} < {upper} THEN '{label}'" for upper, label in bands if upper is not None]
    last = next(label for upper, label in bands if upper is None)
    return "CASE " + " ".join(whens) + f" ELSE '{last}' END"


def select_sql(dialect: Dialect, schema: str = "gold", min_clients: int = MIN_CLIENTS) -> str:
    """The SELECT that produces agg_customer_segment from gold."""
    f = _fns(dialect)
    sk_end = f.date_sk.format(x="am.month_end")
    sk_start = f.date_sk.format(x="am.snapshot_month")
    keys = ", ".join(KEY_COLUMNS)
    order = "client_count, age_band, gender, product_mix, balance_band_aed"

    def kept(expr: str, alias: str) -> str:
        return f"CASE WHEN suppression_reason IS NULL THEN {expr} END AS {alias}"

    return f"""WITH account_month AS (
    SELECT m.month_start AS snapshot_month,
           {f.month_end} AS month_end,
           m.account_sk,
           a.owner_client_sk,
           c.birth_date,
           c.gender,
           d.region,
           m.closing_balance_aed,
           m.credits_aed,
           m.debits_aed,
           a.card_type IS NOT NULL AS has_card
    FROM {schema}.agg_account_month AS m
    JOIN {schema}.dim_account AS a ON a.account_sk = m.account_sk
    JOIN {schema}.dim_client AS c ON c.client_sk = a.owner_client_sk
    JOIN {schema}.dim_district AS d ON d.district_sk = c.district_sk
),
loans AS (
    SELECT am.account_sk,
           am.snapshot_month,
           COUNT(*) AS running_loans,
           SUM(CASE WHEN l.is_problem THEN 1 ELSE 0 END) AS problem_loans
    FROM account_month AS am
    JOIN {schema}.fact_loan AS l
      ON l.account_sk = am.account_sk
     AND l.granted_date_sk <= {sk_end}
     AND (l.finished_date_sk IS NULL OR l.finished_date_sk >= {sk_start})
    GROUP BY am.account_sk, am.snapshot_month
),
banded AS (
    SELECT am.snapshot_month,
           am.region,
           {_band(f.age, AGE_BANDS)} AS age_band,
           am.gender,
           CASE WHEN am.has_card AND COALESCE(lo.running_loans, 0) > 0 THEN 'card and loan'
                WHEN am.has_card THEN 'card'
                WHEN COALESCE(lo.running_loans, 0) > 0 THEN 'loan'
                ELSE 'none' END AS product_mix,
           {_band("am.closing_balance_aed", BALANCE_BANDS)} AS balance_band_aed,
           am.owner_client_sk,
           am.account_sk,
           am.closing_balance_aed,
           am.credits_aed,
           am.debits_aed,
           COALESCE(lo.problem_loans, 0) AS problem_loans
    FROM account_month AS am
    LEFT JOIN loans AS lo
      ON lo.account_sk = am.account_sk AND lo.snapshot_month = am.snapshot_month
),
cells AS (
    SELECT {keys},
           COUNT(DISTINCT owner_client_sk) AS client_count,
           COUNT(DISTINCT account_sk) AS account_count,
           SUM(closing_balance_aed) AS total_balance_aed,
           SUM(credits_aed) AS credits_aed,
           SUM(debits_aed) AS debits_aed,
           SUM(problem_loans) AS problem_loan_count
    FROM banded
    GROUP BY {keys}
),
ranked AS (
    SELECT cells.*,
           SUM(CASE WHEN client_count < {min_clients} THEN 1 ELSE 0 END)
               OVER (PARTITION BY snapshot_month, region) AS primary_in_region,
           ROW_NUMBER() OVER (
               PARTITION BY snapshot_month, region, client_count < {min_clients}
               ORDER BY {order}) AS rank_in_group
    FROM cells
),
flagged AS (
    SELECT ranked.*,
           CASE WHEN client_count < {min_clients} THEN 'primary'
                WHEN primary_in_region = 1 AND rank_in_group = 1 THEN 'secondary'
           END AS suppression_reason
    FROM ranked
)
SELECT {keys},
       {kept("CAST(client_count AS INT)", "client_count")},
       {kept("CAST(account_count AS INT)", "account_count")},
       {kept(f"CAST(total_balance_aed AS {f.dec16})", "total_balance_aed")},
       {kept(f"CAST(total_balance_aed / account_count AS {f.dec12})", "avg_balance_aed")},
       {kept(f"CAST(credits_aed AS {f.dec16})", "credits_aed")},
       {kept(f"CAST(debits_aed AS {f.dec16})", "debits_aed")},
       {kept("CAST(problem_loan_count AS INT)", "problem_loan_count")},
       suppression_reason IS NOT NULL AS suppressed,
       suppression_reason,
       {f.run_id} AS _run_id,
       {f.now} AS _updated_at
FROM flagged"""


def postgres_ddl(schema: str = "gold") -> str:
    keys = ", ".join(KEY_COLUMNS)
    return f"""-- Generated by `python -m e1.serving.segments`; do not edit by hand.
-- BI aggregate for the Power BI segment report and GET /segments. Refresh after each gold
-- load with: REFRESH MATERIALIZED VIEW CONCURRENTLY {schema}.{TABLE};
DROP MATERIALIZED VIEW IF EXISTS {schema}.{TABLE};

CREATE MATERIALIZED VIEW {schema}.{TABLE} AS
{select_sql("postgres", schema)};

CREATE UNIQUE INDEX {TABLE}_pk ON {schema}.{TABLE} ({keys});
CREATE INDEX {TABLE}_region ON {schema}.{TABLE} (region, snapshot_month);
"""


def databricks_sql(catalog: str = "${catalog}") -> str:
    schema = f"{catalog}.gold"
    return f"""-- Generated by `python -m e1.serving.segments`; do not edit by hand.
-- Rebuilt by the gold job after each load; :run_id is bound by the job.
-- The region_filter row filter (e1.governance.policy) is re-applied after the rebuild.
CREATE OR REPLACE TABLE {schema}.{TABLE} AS
{select_sql("databricks", schema)};
"""


def _render() -> dict[Path, str]:
    return {POSTGRES_FILE: postgres_ddl(), DATABRICKS_FILE: databricks_sql()}


def stale_files() -> list[Path]:
    return [p for p, text in _render().items() if not p.exists() or p.read_text() != text]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--check", action="store_true", help="fail if generated SQL is stale")
    args = parser.parse_args(argv)
    if args.check:
        stale = stale_files()
        for path in stale:
            print(f"stale: {path.relative_to(ROOT)}", file=sys.stderr)
        return 1 if stale else 0
    for path, text in _render().items():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
        print(f"wrote {path.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
