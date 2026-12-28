"""Structure and data comparison between two databases."""

from collections.abc import Callable, Iterator
from pathlib import Path

import psycopg
import pytest

from de_core.errors import CommandUsageError, ConfigError
from de_migrate import schema
from de_migrate.change import ChangeSpec, load_change
from de_migrate.data import compare_data
from de_migrate.sandbox import Sandbox, clean_env, with_database

pytestmark = pytest.mark.db
REPO = Path(__file__).resolve().parents[2]

TABLE = """
CREATE SCHEMA gold;
CREATE TABLE gold.account (
    id    integer PRIMARY KEY,
    kind  text CHECK (kind IN ('a', 'b')),
    rate  numeric(5, 2),
    note  text
);
INSERT INTO gold.account VALUES (1, 'a', 0.43, 'x'), (2, 'b', 7.01, 'y'), (3, NULL, 1.50, NULL);
"""

Migrated = Callable[[str], tuple[str, str]]


@pytest.fixture
def migrated(pg_server_dsn: str) -> Iterator[Migrated]:
    """Call with SQL: gives (before, after), a database and a copy with the SQL applied."""
    with Sandbox(pg_server_dsn, REPO, "HEAD") as box:
        before = box.create("before")
        with psycopg.connect(before, autocommit=True) as conn:
            conn.execute(TABLE.encode())
        count = 0

        def apply(statement: str) -> tuple[str, str]:
            nonlocal count
            count += 1
            after = box.create(f"after{count}", copy_of=before)
            with psycopg.connect(after, autocommit=True) as conn:
                conn.execute(statement.encode())
            return before, after

        yield apply


def spec(**kw: object) -> ChangeSpec:
    return ChangeSpec.model_validate({"request": "test", **kw})


def test_declared_rename_passes_and_undeclared_one_fails(migrated: Migrated) -> None:
    dsns = migrated("ALTER TABLE gold.account RENAME kind TO type")
    declared = spec(renames={"gold.account": {"kind": "type"}})
    assert compare_data(*dsns, declared) == ([], [])
    problems, notes = compare_data(*dsns, spec())
    assert problems == ["gold.account.kind: gone, and the change file does not say so"]
    assert notes == ["gold.account.type: new column"]


def test_silent_rounding_is_reported_with_an_example(migrated: Migrated) -> None:
    """Change 10 of the spec: Postgres rounds without an error."""
    dsns = migrated("ALTER TABLE gold.account ALTER rate TYPE numeric(5, 1)")
    problems, _ = compare_data(*dsns, spec())
    assert problems == [
        "gold.account.rate: 2 of 3 values changed, 0 declared (for example 0.43 became 0.4)"
    ]
    assert compare_data(*dsns, spec(value_changes={"gold.account": {"rate": 2}}))[0] == []
    assert compare_data(*dsns, spec(value_changes={"gold.account": {"rate": 1}}))[0]


def test_more_decimals_are_the_same_numbers(migrated: Migrated) -> None:
    dsns = migrated("ALTER TABLE gold.account ALTER rate TYPE numeric(9, 4)")
    assert compare_data(*dsns, spec()) == ([], [])


def test_values_swapped_between_rows_are_caught(migrated: Migrated) -> None:
    dsns = migrated(
        "UPDATE gold.account SET note = CASE id WHEN 1 THEN 'y' ELSE 'x' END WHERE id < 3"
    )
    assert compare_data(*dsns, spec())[0][0].startswith("gold.account.note: 2 of 3 values changed")


def test_lost_rows_and_tables_are_caught(migrated: Migrated) -> None:
    assert compare_data(*migrated("DELETE FROM gold.account WHERE id = 3"), spec())[0] == [
        "gold.account: 3 rows before, 2 after"
    ]
    assert compare_data(*migrated("DROP TABLE gold.account"), spec())[0] == [
        "gold.account: the table is gone"
    ]


def test_drop_must_be_declared_and_must_happen(migrated: Migrated) -> None:
    dropped = migrated("ALTER TABLE gold.account DROP note")
    declared = spec(drops={"gold.account": ["note"]})
    assert compare_data(*dropped, spec())[0]
    assert compare_data(*dropped, declared)[0] == []
    assert compare_data(*migrated("SELECT 1"), declared)[0] == [
        "gold.account.note: declared as dropped but still there"
    ]


def test_a_wrong_name_in_the_change_file_is_caught(migrated: Migrated) -> None:
    problems, _ = compare_data(*migrated("SELECT 1"), spec(drops={"gold.acount": ["note"]}))
    assert problems == ["gold.acount: named in the change file but not in the database"]


def test_schema_comparison_ignores_order_but_not_names(migrated: Migrated) -> None:
    before, after = migrated(
        "ALTER TABLE gold.account DROP note; ALTER TABLE gold.account ADD note text"
    )
    assert schema.compare(schema.read_schema(before), schema.read_schema(after), "a", "b") == []
    before, after = migrated("ALTER TABLE gold.account RENAME kind TO type")
    found = schema.compare(schema.read_schema(before), schema.read_schema(after), "a", "b")
    assert "column gold.account.kind: only in the a" in found
    assert any(line.startswith("constraint gold.account.account_kind_check") for line in found)


def test_rewrites_are_reported(migrated: Migrated) -> None:
    """Change 3 of the spec: more digits is free, more decimals rewrites the table."""
    before, wider = migrated("ALTER TABLE gold.account ALTER rate TYPE numeric(9, 2)")
    assert schema.rewritten(schema.storage(before), schema.storage(wider)) == []
    before, finer = migrated("ALTER TABLE gold.account ALTER rate TYPE numeric(9, 4)")
    assert schema.rewritten(schema.storage(before), schema.storage(finer)) == ["gold.account"]


def test_the_sandbox_removes_everything_it_made(pg_server_dsn: str) -> None:
    with Sandbox(pg_server_dsn, REPO, "HEAD") as box:
        box.create("a")
        tree, run_id = box.base, box.run_id
        assert (tree / "pyproject.toml").exists()
    assert not tree.exists()
    with psycopg.connect(pg_server_dsn) as conn:
        left = conn.execute(
            "SELECT count(*) FROM pg_database WHERE datname LIKE %s", (f"demig_{run_id}%",)
        ).fetchone()
    assert left == (0,)


def test_commands_never_see_configured_databases_or_keys(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("E1BANK_DSN", "E1_TEST_DSN", "OPENROUTER_API_KEY", "GITHUB_TOKEN", "PGPASSWORD"):
        monkeypatch.setenv(name, "secret")
    assert "secret" not in clean_env(REPO).values()


def test_server_dsn_must_be_a_url() -> None:
    assert with_database("postgresql://u:p@h:1/x?sslmode=require", "y") == (
        "postgresql://u:p@h:1/y?sslmode=require"
    )
    with pytest.raises(CommandUsageError):
        with_database("host=localhost dbname=x", "y")


def test_change_file_lists_every_problem(tmp_path: Path) -> None:
    path = tmp_path / "change.yaml"
    path.write_text("renames: {account: {a: b}}\ntypo: 1\n")
    with pytest.raises(ConfigError, match=r"(?s)request.*schema\.table.*typo"):
        load_change(path)
