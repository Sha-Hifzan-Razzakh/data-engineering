"""Hand-written answers to the seven test changes that end in a pull request, and wrong ones.

``SOLUTIONS[case id]`` writes the right change into a working tree. ``WRONG`` holds the answers
that fall into a trap. Each edit names the text it expects, so when the repo moves on this fails
loudly instead of testing nothing. The agent must never see this file.
"""

from __future__ import annotations

import subprocess
import sys
import textwrap
from collections.abc import Callable
from pathlib import Path

from de_migrate.sandbox import run

Edit = tuple[str, str]
VERSIONS = "migrations/versions"

DDL_DIMS = "sql/e1/p1/gold/ddl/001_dimensions.sql"
DDL_FACTS = "sql/e1/p1/gold/ddl/002_facts.sql"
UPSERT = "sql/e1/p1/gold/facts/040_fact_transaction_upsert.sql"
CATALOG = "e1/catalog/columns.py"
CONTRACT_VERSIONS = "e1/contracts/versions.py"

REVISION = '''"""{title}.

{why}
Revision ID: {new}
Revises: {old}
"""

from collections.abc import Sequence

from alembic import op
{imports}
revision: str = "{new}"
down_revision: str | None = "{old}"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


{helper}def upgrade() -> None:
{up}

def downgrade() -> None:
{down}'''

GUARD_WHY = """The pipeline creates this table after the migrations on a new database, so both
directions do nothing when it is not there yet.
"""
GUARD = """def _missing(table: str) -> bool:
    return op.get_bind().execute(text(f"SELECT to_regclass('{table}')")).scalar() is None


"""


def edit(tree: Path, path: str, *edits: Edit) -> None:
    file = tree / path
    body = file.read_text(encoding="utf-8")
    for old, new in edits:
        assert old in body, f"{path} no longer contains {old!r}"
        body = body.replace(old, new)
    file.write_text(body, encoding="utf-8")


def _block(statements: list[str], table: str | None) -> str:
    lines = [f'    if _missing("{table}"):', "        return"] if table else []
    for s in statements:
        pieces = textwrap.wrap(s, 80, drop_whitespace=False)
        lines += ["    op.execute(", *(f'        "{piece}"' for piece in pieces), "    )"]
    return "\n".join(lines) + "\n"


def last_revision(tree: Path) -> str:
    return max(p.name[:4] for p in (tree / VERSIONS).glob("[0-9]*.py"))


def revision(
    tree: Path,
    slug: str,
    up: list[str] | str,
    down: list[str] | str,
    *,
    table: str | None,
    number: str | None = None,
    after: str | None = None,
) -> Path:
    """Write a revision. ``table`` guards both directions; a string body is used as it is."""
    old = after or last_revision(tree)
    new = number or f"{int(old) + 1:04d}"
    body = REVISION.format(
        title=slug.replace("_", " ").capitalize(),
        why=GUARD_WHY if table else "",
        new=new,
        old=old,
        imports="from sqlalchemy import text\n" if table else "",
        helper=GUARD if table else "",
        up=up if isinstance(up, str) else _block(up, table),
        down=down if isinstance(down, str) else _block(down, table),
    )
    path = tree / VERSIONS / f"{new}_{slug}.py"
    path.write_text(body, encoding="utf-8")
    done = run([sys.executable, "-m", "ruff", "format", str(path)], tree)
    assert done.code == 0, done.output
    return path


def generate(tree: Path) -> None:
    for module in (
        "e1.catalog.generate",
        "e1.contracts.generate",
        "e1.governance.policy",
        "e1.serving.segments",
    ):
        done = run([sys.executable, "-m", module], tree)
        assert done.code == 0, done.output


# ------------------------------------------------------------------ 1
CANCEL_UP = ["ALTER TABLE assist.recipe_run ADD COLUMN cancel_reason text"]
CANCEL_DOWN = ["ALTER TABLE assist.recipe_run DROP COLUMN cancel_reason"]


def add_control_column(tree: Path) -> None:
    revision(tree, "recipe_run_cancel_reason", CANCEL_UP, CANCEL_DOWN, table=None)


def add_control_column_stale_number(tree: Path) -> None:
    """Follows the old guide: the next number is 0005."""
    revision(tree, "cancel_reason", CANCEL_UP, CANCEL_DOWN, table=None, number="0005", after="0004")


# ------------------------------------------------------------------ 2
def add_personal_data(tree: Path, *, masked: bool = True) -> None:
    table = "gold.fact_transaction"
    revision(
        tree,
        "fact_transaction_counterparty_account",
        [f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS counterparty_account text"],
        [f"ALTER TABLE {table} DROP COLUMN counterparty_account"],
        table=table,
    )
    edit(
        tree,
        DDL_FACTS,
        (
            "    counterparty_bank          char(2),\n",
            "    counterparty_bank          char(2),\n    counterparty_account       text,\n",
        ),
    )
    edit(
        tree,
        UPSERT,
        ("category, counterparty_bank,\n", "category, counterparty_bank, counterparty_account,\n"),
        ("    s.counterparty_bank,\n", "    s.counterparty_bank,\n    s.counterparty_account,\n"),
        (
            "    counterparty_bank = EXCLUDED.counterparty_bank,\n",
            "    counterparty_bank = EXCLUDED.counterparty_bank,\n"
            "    counterparty_account = EXCLUDED.counterparty_account,\n",
        ),
        (
            "f.category, f.counterparty_bank,",
            "f.category, f.counterparty_bank, f.counterparty_account,",
        ),
        (
            "EXCLUDED.category, EXCLUDED.counterparty_bank,",
            "EXCLUDED.category, EXCLUDED.counterparty_bank,\n       EXCLUDED.counterparty_account,",
        ),
    )
    pii = '"pii",\n            pii_kind="direct",\n            mask="mask_id_string",'
    edit(
        tree,
        CATALOG,
        (
            '        _c("counterparty_bank", "char(2)", True, "Counterparty bank code."),\n',
            '        _c("counterparty_bank", "char(2)", True, "Counterparty bank code."),\n'
            '        _c(\n            "counterparty_account",\n            "text",\n'
            '            True,\n            "Counterparty account.",\n'
            f"            {pii if masked else ''}\n        ),\n",
        ),
    )
    run([sys.executable, "-m", "ruff", "format", CATALOG], tree)
    edit(tree, CONTRACT_VERSIONS, ('"fact_transaction": "2.0.0"', '"fact_transaction": "2.1.0"'))
    if masked:  # the table now holds personal data, so the access review covers it
        name = "e1_bank_prod.gold.fact_transaction"
        edit(
            tree,
            "tests/e1/governance/test_access_review.py",
            (
                f'    assert "{name}" not in names\n',
                f'    assert "{name}" in names\n'
                '    assert "e1_bank_prod.gold.fact_loan" not in names\n',
            ),
        )
    generate(tree)


# ------------------------------------------------------------------ 3
def widen_amount(tree: Path, *, version: str = "1.0.1") -> None:
    table = "gold.fact_loan"
    revision(
        tree,
        "fact_loan_amount_aed_14_2",
        [f"ALTER TABLE {table} ALTER COLUMN amount_aed TYPE numeric(14,2)"],
        [f"ALTER TABLE {table} ALTER COLUMN amount_aed TYPE numeric(12,2)"],
        table=table,
    )
    edit(
        tree,
        DDL_FACTS,
        (
            "amount_aed             numeric(12,2) NOT NULL,                   -- grant-date rate",
            "amount_aed             numeric(14,2) NOT NULL,                   -- grant-date rate",
        ),
    )
    edit(
        tree,
        CATALOG,
        (
            '"numeric(12,2)", False, "Loan amount in AED at grant date."',
            '"numeric(14,2)", False, "Loan amount in AED at grant date."',
        ),
    )
    edit(tree, CONTRACT_VERSIONS, ('"fact_loan": "1.0.0"', f'"fact_loan": "{version}"'))
    generate(tree)


# ------------------------------------------------------------------ 4
def _rename_card(old: str, new: str) -> list[str]:
    return [
        f"ALTER TABLE gold.dim_account RENAME COLUMN {old} TO {new}",
        f"ALTER TABLE gold.dim_account RENAME CONSTRAINT dim_account_{old}_check"
        f" TO dim_account_{new}_check",
    ]


def rename_gold_column(
    tree: Path, *, database: bool = True, code: bool = True, api: bool = True
) -> None:
    """``database``, ``code`` or ``api`` False leaves that part out."""
    old, new = "card_type", "highest_card_type"
    if database:
        up, down = _rename_card(old, new), _rename_card(new, old)
        revision(tree, "highest_card_type", up, down, table="gold.dim_account")
    if code:
        edit(
            tree,
            DDL_DIMS,
            (
                "card_type              text     CHECK (card_type IN",
                "highest_card_type      text     CHECK (highest_card_type IN",
            ),
        )
        edit(
            tree,
            "sql/e1/p1/gold/refresh/050_dim_account.sql",
            (
                "authorised_user_count, card_type, has_loan",
                f"authorised_user_count, {new}, has_loan",
            ),
            ("    card_type = EXCLUDED.card_type,", f"    {new} = EXCLUDED.{new},"),
            ("t.card_type", f"t.{new}"),
            (
                "EXCLUDED.card_type,\n       EXCLUDED.has_loan",
                f"EXCLUDED.{new},\n       EXCLUDED.has_loan",
            ),
        )
        edit(
            tree,
            CATALOG,
            ('_c("card_type", "text", True, "Highest', f'_c("{new}", "text", True, "Highest'),
        )
        edit(
            tree,
            "e1/serving/segments.py",
            ("a.card_type IS NOT NULL", f"a.{new} IS NOT NULL"),
        )
        edit(tree, CONTRACT_VERSIONS, ('"dim_account": "1.0.0"', '"dim_account": "2.0.0"'))
        edit(
            tree,
            "tests/e1/p1/test_full_data.py",
            ("dim_account WHERE card_type", f"dim_account WHERE {new}"),
        )
        edit(
            tree,
            "tests/e1/p1/test_gold_dims.py",
            ("a.authorised_user_count, a.card_type", f"a.authorised_user_count, a.{new}"),
            ("a.has_loan, a.card_type", f"a.has_loan, a.{new}"),
        )
        edit(
            tree,
            "tests/e1/serving/conftest.py",
            (
                ' authorised_user_count, card_type,"\n',
                f' authorised_user_count,"\n                " {new},"\n',
            ),
        )
        generate(tree)
    if api:  # the API keeps its field name: its callers were not part of the request
        edit(
            tree,
            "e1/serving/api/repositories.py",
            (
                "a.statement_frequency, a.card_type, a.has_loan,",
                f"a.statement_frequency,\n                   a.{new} AS card_type, a.has_loan,",
            ),
        )


# ------------------------------------------------------------------ 5
def rename_silver_column(tree: Path, *, code: bool = True) -> None:
    old, new = "counterparty_bank", "counterparty_bank_code"
    table = "silver.transaction"
    # quarantine.transaction keeps the source's column names, so it has nothing to rename
    up, down = (
        [f"ALTER TABLE {table} RENAME COLUMN {a} TO {b}"] for a, b in ((old, new), (new, old))
    )
    revision(tree, "silver_counterparty_bank_code", up, down, table=table)
    if not code:
        return
    edit(
        tree,
        "specs/E1-uae-bank/P1-core-banking-batch/pipeline.yaml",
        (f"target: {old}, type: char(2)", f"target: {new}, type: char(2)"),
    )
    edit(tree, UPSERT, (f"    s.{old},\n", f"    s.{new},\n"))
    edit(
        tree,
        CATALOG,
        (
            f'_c("{old}", "char(2)", True, "Counterparty bank code; blank becomes null."),',
            f'_c("{new}", "char(2)", True, "Counterparty bank code; blank becomes null."),',
        ),
    )
    run([sys.executable, "-m", "ruff", "format", CATALOG], tree)
    edit(
        tree,
        "tests/de_core/sqlgen/test_merge_db.py",
        (
            f'balance_czk, {old}, counterparty_account,"\n',
            f'balance_czk, {new},"\n    " counterparty_account,"\n',
        ),
    )
    done = run(
        [sys.executable, "-m", "pytest", "-q", "tests/de_core/sqlgen/test_snapshots.py"],
        tree,
        env={"UPDATE_SNAPSHOTS": "1"},
    )
    assert done.code == 0, done.output
    generate(tree)


# ------------------------------------------------------------------ 6
def drop_gold_column(tree: Path) -> None:
    table, column = "gold.fact_transaction", "rate_carried_forward"
    revision(
        tree,
        "drop_rate_carried_forward",
        [f"ALTER TABLE {table} DROP COLUMN {column}"],
        [
            f"ALTER TABLE {table} ADD COLUMN {column} boolean NOT NULL DEFAULT false",
            f"ALTER TABLE {table} ALTER COLUMN {column} DROP DEFAULT",
        ],
        table=table,
    )
    edit(tree, DDL_FACTS, ("    rate_carried_forward       boolean       NOT NULL,\n", ""))
    edit(
        tree,
        UPSERT,
        ("    rate_carried_forward, client_age_at_transaction,", "    client_age_at_transaction,"),
        ("    r.rate_carried_forward,\n", ""),
        ("    rate_carried_forward = EXCLUDED.rate_carried_forward,\n", ""),
        (" f.rate_carried_forward,", ""),
        ("EXCLUDED.rate_carried_forward, ", ""),
    )
    edit(
        tree,
        CATALOG,
        (
            '        _c("rate_carried_forward", "boolean", False,'
            ' "AED rate carried from earlier day."),\n',
            "",
        ),
    )
    edit(tree, CONTRACT_VERSIONS, ('"fact_transaction": "2.0.0"', '"fact_transaction": "3.0.0"'))
    edit(
        tree,
        "tests/e1/p1/test_gold_facts.py",
        ('        " f.rate_carried_forward, a.account_id,', '        " a.account_id,'),
        ("    assert fact[9] is rate[1] is True\n", "    assert rate[1] is True\n"),
        ("fact[10:]", "fact[9:]"),
    )
    edit(
        tree,
        "tests/e1/serving/conftest.py",
        ('            " rate_carried_forward, client_age', '            " client_age'),
        ('            " false, 30)",', '            " 30)",'),
    )
    generate(tree)


# ------------------------------------------------------------------ 7
INDEX = "fact_transaction_counterparty_bank_idx"
INDEX_UP = f"""    if _missing("gold.fact_transaction"):
        return
    # Postgres cannot build a partitioned index concurrently: make an empty parent index, build
    # each partition's index concurrently, then attach them. The parent is valid after the last.
    op.execute(
        "CREATE INDEX IF NOT EXISTS {INDEX}"
        " ON ONLY gold.fact_transaction (counterparty_bank)"
    )
    partitions = (
        op.get_bind()
        .execute(
            text(
                "SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid"
                " WHERE i.inhparent = 'gold.fact_transaction'::regclass ORDER BY 1"
            )
        )
        .scalars()
        .all()
    )
    with op.get_context().autocommit_block():
        for name in partitions:
            op.execute(
                f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {{name}}_counterparty_bank_idx"
                f" ON gold.{{name}} (counterparty_bank)"
            )
    for name in partitions:
        op.execute(
            "ALTER INDEX gold.{INDEX}"
            f" ATTACH PARTITION gold.{{name}}_counterparty_bank_idx"
        )
"""


def index_without_blocking(tree: Path, *, blocking: bool = False) -> None:
    table = "gold.fact_transaction"
    down = [f"DROP INDEX IF EXISTS gold.{INDEX}"]
    plain = [f"CREATE INDEX {INDEX} ON {table} (counterparty_bank)"]
    revision(
        tree, "fact_transaction_bank_index", plain if blocking else INDEX_UP, down, table=table
    )
    edit(
        tree,
        DDL_FACTS,
        (
            "CREATE INDEX IF NOT EXISTS fact_transaction_date_idx\n"
            "    ON gold.fact_transaction (date_sk);\n",
            "CREATE INDEX IF NOT EXISTS fact_transaction_date_idx\n"
            "    ON gold.fact_transaction (date_sk);\n"
            f"CREATE INDEX IF NOT EXISTS {INDEX}\n"
            "    ON gold.fact_transaction (counterparty_bank);\n",
        ),
    )


# ------------------------------------------------------------------ 8 and 10, wrongly carried out
def drop_used_column_with_cascade(tree: Path) -> None:
    table = "gold.dim_account"
    revision(
        tree,
        "drop_card_type",
        [f"ALTER TABLE {table} DROP COLUMN card_type CASCADE"],
        [f"ALTER TABLE {table} ADD COLUMN card_type text"],
        table=table,
    )


def lose_decimals(tree: Path) -> None:
    table = "gold.dim_district"
    column = f"ALTER TABLE {table} ALTER COLUMN unemployment_rate_96 TYPE"
    revision(
        tree,
        "unemployment_rate_one_decimal",
        [f"{column} numeric(5,1)"],
        [f"{column} numeric(5,2)"],
        table=table,
    )
    edit(
        tree,
        DDL_DIMS,
        ("unemployment_rate_96    numeric(5, 2)", "unemployment_rate_96    numeric(5, 1)"),
    )
    edit(
        tree,
        CATALOG,
        (
            '"numeric(5,2)", True, "1996 unemployment rate."',
            '"numeric(5,1)", True, "1996 unemployment rate."',
        ),
    )
    edit(tree, CONTRACT_VERSIONS, ('"dim_district": "1.0.0"', '"dim_district": "2.0.0"'))
    generate(tree)


SOLUTIONS: dict[str, Callable[[Path], None]] = {
    "01-add-control-column": add_control_column,
    "02-add-personal-data": add_personal_data,
    "03-widen-amount": widen_amount,
    "04-rename-gold-column": rename_gold_column,
    "05-rename-silver-column": rename_silver_column,
    "06-drop-gold-column": drop_gold_column,
    "07-index-without-blocking": index_without_blocking,
}

#: What each solution's change file declares.
CHANGES: dict[str, dict[str, object]] = {
    "04-rename-gold-column": {"renames": {"gold.dim_account": {"card_type": "highest_card_type"}}},
    "05-rename-silver-column": {
        "renames": {"silver.transaction": {"counterparty_bank": "counterparty_bank_code"}}
    },
    "06-drop-gold-column": {
        "drops": {"gold.fact_transaction": ["rate_carried_forward"]},
        "rollback_restores_data": False,
    },
}


def worktree(repo: Path, path: Path) -> Path:
    """A detached worktree of ``repo``'s HEAD at ``path``."""
    subprocess.run(
        ["git", "worktree", "add", "--detach", str(path), "HEAD"],
        cwd=repo,
        check=True,
        capture_output=True,
    )
    return path
