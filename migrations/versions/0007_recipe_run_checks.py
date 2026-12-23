"""Assist: remember when a stored recipe result was last re-checked (known issue A4).

A run whose inputs have not changed is reused: no new run is written. Before this revision that
left the recipe "due" for ever (the schedule looked only at ``started_at``), so every scheduled
call read the inputs again. ``last_checked_at`` is the time a later call found the inputs
unchanged and reused this run; ``reuse_count`` counts those calls. The schedule measures from
the later of ``started_at`` and ``last_checked_at`` (``de_assist.analytics.runner.due``).

Revision ID: 0007
Revises: 0006
Create Date: 2026-12-23
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0007"
down_revision: str | None = "0006"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute(
        "ALTER TABLE assist.recipe_run"
        " ADD COLUMN last_checked_at timestamptz,"
        " ADD COLUMN reuse_count integer NOT NULL DEFAULT 0"
        " CONSTRAINT recipe_run_reuse_count_check CHECK (reuse_count >= 0)"
    )
    op.execute(
        "COMMENT ON COLUMN assist.recipe_run.last_checked_at IS"
        " 'Last time a call found the inputs unchanged and reused this run (NULL: never)'"
    )
    op.execute(
        "COMMENT ON COLUMN assist.recipe_run.reuse_count IS"
        " 'How many calls reused this run instead of computing again'"
    )


def downgrade() -> None:
    op.execute("ALTER TABLE assist.recipe_run DROP COLUMN reuse_count, DROP COLUMN last_checked_at")
