"""Change 4 of the migration agent spec, written by hand: rename ``gold.dim_account.card_type``.

The trap is that ``silver.card`` has a column of the same name, which must stay. Each edit names
the text it expects, so when the repo moves on this fails loudly instead of testing nothing.
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

from de_migrate.sandbox import run

CHANGE = """\
request: Rename gold.dim_account.card_type to highest_card_type
renames:
  gold.dim_account: {card_type: highest_card_type}
"""

REVISION = '''"""Rename gold.dim_account.card_type to highest_card_type.

The gold tables are created by the P1 build, after the migrations on a new database, so both
directions do nothing when the table is not there yet.

Revision ID: @NEW@
Revises: @OLD@
"""

from collections.abc import Sequence

from alembic import op
from sqlalchemy import text

revision: str = "@NEW@"
down_revision: str | None = "@OLD@"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def _rename(old: str, new: str) -> None:
    found = op.get_bind().execute(text("SELECT to_regclass('gold.dim_account')")).scalar()
    if found is None:
        return
    op.execute(f"ALTER TABLE gold.dim_account RENAME COLUMN {old} TO {new}")
    op.execute(
        "ALTER TABLE gold.dim_account"
        f" RENAME CONSTRAINT dim_account_{old}_check TO dim_account_{new}_check"
    )


def upgrade() -> None:
    _rename("card_type", "highest_card_type")


def downgrade() -> None:
    _rename("highest_card_type", "card_type")
'''

CODE_EDITS: tuple[tuple[str, tuple[tuple[str, str], ...]], ...] = (
    (
        "sql/e1/p1/gold/ddl/001_dimensions.sql",
        (
            (
                "card_type              text     CHECK (card_type IN",
                "highest_card_type      text     CHECK (highest_card_type IN",
            ),
        ),
    ),
    (
        "sql/e1/p1/gold/refresh/050_dim_account.sql",
        (
            ("authorised_user_count, card_type, has_loan", "authorised_user_count, @, has_loan"),
            ("    card_type = EXCLUDED.card_type,", "    @ = EXCLUDED.@,"),
            ("t.card_type", "t.@"),
            (
                "EXCLUDED.card_type,\n       EXCLUDED.has_loan",
                "EXCLUDED.@,\n       EXCLUDED.has_loan",
            ),
        ),
    ),
    (
        "e1/catalog/columns.py",
        (('_c("card_type", "text", True, "Highest', '_c("@", "text", True, "Highest'),),
    ),
    ("e1/serving/segments.py", (("a.card_type IS NOT NULL", "a.@ IS NOT NULL"),)),
    ("e1/contracts/versions.py", (('"dim_account": "1.0.0"', '"dim_account": "2.0.0"'),)),
)
#: The API keeps its field name: callers were not part of the request.
API_EDIT = (
    "e1/serving/api/repositories.py",
    (
        (
            "a.statement_frequency, a.card_type, a.has_loan,",
            "a.statement_frequency,\n                   a.@ AS card_type, a.has_loan,",
        ),
    ),
)
TEST_EDITS = (
    ("tests/e1/p1/test_full_data.py", (("dim_account WHERE card_type", "dim_account WHERE @"),)),
    (
        "tests/e1/p1/test_gold_dims.py",
        (
            ("a.authorised_user_count, a.card_type", "a.authorised_user_count, a.@"),
            ("a.has_loan, a.card_type", "a.has_loan, a.@"),
        ),
    ),
    (
        "tests/e1/serving/conftest.py",
        (
            (
                ' authorised_user_count, card_type,"\n',
                ' authorised_user_count,"\n                " @,"\n',
            ),
        ),
    ),
)
GENERATORS = (
    "e1.catalog.generate",
    "e1.contracts.generate",
    "e1.governance.policy",
    "e1.serving.segments",
)


def _edit(tree: Path, path: str, edits: tuple[tuple[str, str], ...]) -> None:
    file = tree / path
    text = file.read_text(encoding="utf-8")
    for old, new in edits:
        assert old in text, f"{path} no longer contains {old!r}"
        text = text.replace(old, new.replace("@", "highest_card_type"))
    file.write_text(text, encoding="utf-8")


def write_revision(tree: Path) -> None:
    last = max(p.name[:4] for p in (tree / "migrations/versions").glob("[0-9]*.py"))
    new = f"{int(last) + 1:04d}"
    body = REVISION.replace("@NEW@", new).replace("@OLD@", last)
    path = tree / f"migrations/versions/{new}_highest_card_type.py"
    path.write_text(body, encoding="utf-8")


def apply(tree: Path, *, api: bool = True, pipeline: bool = True) -> None:
    """Write the change into ``tree``. ``api`` or ``pipeline`` False leaves that part out."""
    write_revision(tree)
    if pipeline:
        for path, edits in CODE_EDITS:
            _edit(tree, path, edits)
        for path, edits in TEST_EDITS:
            _edit(tree, path, edits)
        for module in GENERATORS:
            done = run([sys.executable, "-m", module], tree)
            assert done.code == 0, done.output
    if api:
        _edit(tree, *API_EDIT)


def worktree(repo: Path, path: Path) -> Path:
    """A detached worktree of ``repo``'s HEAD at ``path``."""
    subprocess.run(
        ["git", "worktree", "add", "--detach", str(path), "HEAD"],
        cwd=repo,
        check=True,
        capture_output=True,
    )
    return path
