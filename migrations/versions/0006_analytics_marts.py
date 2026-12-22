"""Assist: one analytics mart per recipe (docs/assist/SPEC.md section 5.3).

Each table holds the rows of every run of its recipe, append-only: the standard columns say
which ``assist.recipe_run`` wrote the row, when it ran (``analysed_at``), how current its inputs
were (``data_as_of``, ``business_as_of``), the recipe version and the params hash; the recipe's
own columns follow. "Latest" is the newest succeeded run, so nothing is ever overwritten and a
past answer can always be re-read. Deleting a recipe run deletes its rows.

Column names and order match the recipes' declared columns
(``de_assist/analytics/recipes``); ``tests/assist/analytics`` checks that they stay equal.

Revision ID: 0006
Revises: 0005
Create Date: 2026-12-22
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0006"
down_revision: str | None = "0005"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

STANDARD = """
    recipe_run_id   bigint      NOT NULL REFERENCES assist.recipe_run ON DELETE CASCADE,
    analysed_at     timestamptz NOT NULL,
    data_as_of      timestamptz,
    business_as_of  timestamptz,
    recipe_version  text        NOT NULL,
    params_hash     char(64)    NOT NULL,"""

#: table -> (recipe columns DDL, key columns, comment)
MARTS: dict[str, tuple[str, str, str]] = {
    "run_reliability_daily": (
        """
    pipeline_id       text           NOT NULL,
    day               date           NOT NULL,
    runs              integer        NOT NULL,
    succeeded         integer        NOT NULL,
    failed            integer        NOT NULL,
    skipped           integer        NOT NULL,
    success_rate      numeric(5, 2),
    p50_duration_s    numeric(12, 1),
    p95_duration_s    numeric(12, 1),
    rows_written      bigint         NOT NULL,
    rows_quarantined  bigint         NOT NULL,""",
        "pipeline_id, day",
        "Runs per pipeline per day: outcomes, success rate (%), p50/p95 duration (s), rows.",
    ),
    "step_duration_profile": (
        """
    pipeline_id       text           NOT NULL,
    step              text           NOT NULL,
    runs              integer        NOT NULL,
    p50_s             numeric(12, 1),
    p95_s             numeric(12, 1),
    max_s             numeric(12, 1),
    share_of_run_pct  numeric(7, 2),""",
        "pipeline_id, step",
        "Time per step per run (p50/p95/max, s) and its share of run time (%).",
    ),
    "quarantine_trend": (
        """
    pipeline_id             text           NOT NULL,
    entity                  text           NOT NULL,
    rule                    text           NOT NULL,
    day                     date           NOT NULL,
    rows                    bigint         NOT NULL,
    change_vs_prev_day_pct  numeric(14, 2),
    share_of_entity_pct     numeric(5, 2),""",
        "pipeline_id, entity, rule, day",
        "Quarantined rows per rule per day, change vs the day before (%), share of entity (%).",
    ),
    "freshness_sla": (
        """
    pipeline_id      text           NOT NULL,
    entity           text           NOT NULL,
    last_success_at  timestamptz,
    lag_hours        numeric(12, 2),
    sla_hours        numeric(8, 2)  NOT NULL,
    breached         boolean        NOT NULL,""",
        "pipeline_id, entity",
        "Hours since the last succeeded load per entity against its SLA.",
    ),
    "reconciliation_health": (
        """
    pipeline_id           text           NOT NULL,
    entity                text           NOT NULL,
    runs_checked          integer        NOT NULL,
    mismatches            integer        NOT NULL,
    mismatch_rate         numeric(5, 2),
    last_mismatch_run_id  bigint,""",
        "pipeline_id, entity",
        "Runs checked against the source count, mismatches and mismatch rate (%).",
    ),
    "account_balance_trend": (
        """
    month_start            date           NOT NULL,
    accounts               integer,
    closing_balance_aed    numeric(18, 2),
    mom_change_pct         numeric(14, 2),
    avg_daily_balance_aed  numeric(18, 2),
    credits_aed            numeric(18, 2),
    debits_aed             numeric(18, 2),""",
        "month_start",
        "AED balances per month over all accounts, with month-on-month change (%).",
    ),
    "complaint_trend": (
        """
    product          text           NOT NULL,
    month_start      date           NOT NULL,
    complaints       integer        NOT NULL,
    timely_pct       numeric(5, 2),
    mom_change_pct   numeric(14, 2),
    rolling_3m_avg   numeric(14, 2),""",
        "product, month_start",
        "Complaints per product per month, timely (%), change (%) and 3-month rolling average.",
    ),
    "bank_quarter_movers": (
        """
    quarter                text           NOT NULL,
    cert                   integer        NOT NULL,
    bank_name              text           NOT NULL,
    assets_aed             numeric(20, 2),
    assets_qoq_change_pct  numeric(14, 2),
    rank_by_change         integer,""",
        "quarter, cert",
        "Banks ranked by quarter-on-quarter change in total assets (AED, %).",
    ),
}


def upgrade() -> None:
    op.execute("CREATE SCHEMA IF NOT EXISTS analytics")
    for table, (columns, key, comment) in MARTS.items():
        op.execute(
            f"CREATE TABLE analytics.{table} ({STANDARD}{columns}\n"
            f"    PRIMARY KEY (recipe_run_id, {key})\n)"
        )
        op.execute(f"COMMENT ON TABLE analytics.{table} IS '{comment}'")


def downgrade() -> None:
    for table in reversed(list(MARTS)):
        op.execute(f"DROP TABLE IF EXISTS analytics.{table}")
