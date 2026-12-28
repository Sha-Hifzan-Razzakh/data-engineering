"""Which SQL a migration may run, before it runs (text) and as sent (statements)."""

from pathlib import Path

import pytest

from de_migrate.statements import problems, revision_problems, split


def test_split_keeps_quoted_semicolons_and_drops_comments() -> None:
    script = "SELECT 'a;b'; -- c;d\nDO $$ BEGIN PERFORM 1; END $$; /* e; */ SELECT \"x;y\""
    assert split(script) == [
        "SELECT 'a;b'",
        "DO $$ BEGIN PERFORM 1; END $$",
        'SELECT "x;y"',
    ]


@pytest.mark.parametrize(
    "statement",
    [
        "ALTER TABLE gold.t ADD COLUMN a text REFERENCES gold.u ON DELETE CASCADE",
        "COMMENT ON COLUMN gold.t.a IS 'never use CASCADE or TRUNCATE here'",
        "CREATE INDEX i ON ONLY gold.t (a)",
        "UPDATE gold.t SET a = 1",
        "DO $$ BEGIN PERFORM 1; END $$",
    ],
)
def test_allowed(statement: str) -> None:
    assert problems(statement) == []


@pytest.mark.parametrize(
    ("statement", "reason"),
    [
        ("ALTER TABLE gold.t DROP COLUMN a CASCADE", "CASCADE"),
        ("TRUNCATE gold.t", "TRUNCATE"),
        ("DELETE FROM gold.t", "DELETE"),
        ("DROP SCHEMA gold", "more than a table"),
        ("GRANT ALL ON gold.t TO public", "not allowed"),
        ("DO $$ BEGIN EXECUTE 'DROP TABLE gold.t CASCADE'; END $$", "CASCADE"),
        ("SELECT 1; VACUUM", "not allowed: VACUUM"),
    ],
)
def test_refused(statement: str, reason: str) -> None:
    assert any(reason in p for p in problems(statement))


def test_revision_docstrings_and_comments_do_not_count(tmp_path: Path) -> None:
    path = tmp_path / "0008_x.py"
    path.write_text(
        '"""Drops nothing with CASCADE."""\n'
        "# CASCADE would be wrong\n"
        "def upgrade():\n"
        '    """No CASCADE."""\n'
        '    name = "a"\n'
        '    op.execute(f"ALTER TABLE t DROP COLUMN {name} CASCADE")\n'
    )
    assert revision_problems(path) == ["0008_x.py:6: CASCADE drops objects unnamed"]


def test_the_rules_fit_the_revisions_already_in_the_repo() -> None:
    """Only the revisions that remove whole schemas on the way down are refused."""
    versions = Path(__file__).resolve().parents[2] / "migrations/versions"
    refused = [p for f in sorted(versions.glob("0*.py")) for p in revision_problems(f)]
    # 0001, 0002 and 0005 drop whole schemas in downgrade(): fine for "remove everything",
    # not for a table change.
    assert {p.split("_")[0] for p in refused} <= {"0001", "0002", "0005"}, refused
