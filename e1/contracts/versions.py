"""Contract versions, one per gold table.

The catalog describes what each table holds; this module records the version of the promise
made to consumers. Bump the major version for a breaking change (column removed or renamed,
type narrowed, a column made required, primary key changed); `e1.contracts.compat` fails a
PR that makes a breaking change without one.
"""

from __future__ import annotations

CONTRACT_VERSIONS: dict[str, str] = {
    "dim_date": "1.0.0",
    "dim_district": "1.0.0",
    "dim_client": "2.0.0",
    "dim_account": "1.0.0",
    "fact_transaction": "2.0.0",
    "fact_account_balance_daily": "1.0.0",
    "fact_loan": "1.0.0",
    "agg_account_month": "1.0.0",
}

# Freshness promised per table (P2 requirement: daily gold ready by 08:00 Asia/Dubai).
# dim_date is static for the life of the project.
LATENCY_DAYS: dict[str, int] = {name: 1 for name in CONTRACT_VERSIONS if name != "dim_date"}
