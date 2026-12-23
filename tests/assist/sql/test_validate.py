"""The validator of model-written SQL (SPEC 16.3): what may run, and the reason for what may not.

No database: the existence check gets the table names a schema context would give.
"""

from __future__ import annotations

import pytest

from de_assist.config import DEFAULT_SQL_DENY_FUNCTIONS, SqlConfig
from de_assist.sql.validate import SqlRejected, check_sql, validate_sql, wrap_limit

ALLOW = SqlConfig().allow
TABLES = frozenset(
    {
        "ctl.run",
        "ctl.step_log",
        "ctl.pipeline",
        "gold.agg_account_month",
        "gold.dim_client",
        "analytics.run_reliability_daily",
    }
)


def check(sql: str, *, allow: list[str] | None = None, tables: frozenset[str] | None = TABLES):
    return check_sql(
        sql, allow=allow or ALLOW, deny_functions=DEFAULT_SQL_DENY_FUNCTIONS, tables=tables
    )


def rejected(sql: str, **kw: object) -> str:
    v = check(sql, **kw)  # type: ignore[arg-type]
    assert not v.ok, f"expected a rejection: {sql}"
    assert v.problems
    return "; ".join(v.problems)


# --- what may run ------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT pipeline_id, count(*) AS runs FROM ctl.run GROUP BY pipeline_id",
        "select r.status, count(*) from ctl.run r join ctl.step_log s on s.run_id = r.run_id "
        "group by 1",
        "WITH r AS (SELECT * FROM ctl.run WHERE status = 'failed') SELECT r.run_id FROM r",
        "SELECT status FROM ctl.run UNION ALL SELECT status FROM ctl.step_log",
        "SELECT run_id FROM ctl.run INTERSECT SELECT run_id FROM ctl.step_log",
        "(SELECT run_id FROM ctl.run)",
        "SELECT run_id FROM ctl.run WHERE run_id IN (SELECT run_id FROM ctl.step_log)",
        "SELECT month_start, sum(closing_balance_aed) AS bal FROM gold.agg_account_month "
        "GROUP BY 1 ORDER BY 1",
        "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM ended_at - "
        "started_at)) AS p50 FROM ctl.run",
        "SELECT count(*) FILTER (WHERE status = 'failed') AS failed FROM ctl.run",
        "SELECT date_trunc('day', started_at) AS day, count(*) FROM ctl.run "
        "WHERE started_at > now() - interval '7 days' GROUP BY 1",
        "SELECT g AS n FROM generate_series(1, 3) AS g JOIN ctl.run r ON r.run_id = g",
        "SELECT status FROM ctl.run WHERE status = 'a;b'",  # a semicolon inside a string
        "SELECT status FROM ctl.run;",  # one trailing semicolon
        'SELECT "status" FROM "ctl"."run"',
        "SELECT * FROM analytics.run_reliability_daily",
    ],
)
def test_reads_of_allowed_tables_pass(sql: str) -> None:
    v = check(sql)
    assert v.ok, v.problems
    assert v.sql and v.tables and set(v.tables) <= TABLES


def test_the_result_names_the_tables_and_a_normalised_statement() -> None:
    v = check(
        "with x as (select run_id from ctl.run) -- a comment\n"
        "select x.run_id, s.step from x join ctl.step_log s using (run_id) /* another */"
    )
    assert v.ok and v.tables == ("ctl.run", "ctl.step_log")
    assert v.sql is not None and "comment" not in v.sql and "another" not in v.sql
    assert v.sql.startswith("WITH x AS")
    again = check(v.sql)  # the normalised text is itself valid and the same
    assert again.ok and again.sql == v.sql
    assert validate_sql(v.sql, allow=ALLOW, tables=TABLES).sql == v.sql


def test_wrap_limit_caps_the_statement() -> None:
    assert wrap_limit("SELECT 1 FROM ctl.run", 501) == (
        "SELECT * FROM (\nSELECT 1 FROM ctl.run\n) AS q\nLIMIT 501"
    )


# --- one statement -----------------------------------------------------------------------------


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT 1 FROM ctl.run; DELETE FROM ctl.run",
        "SELECT 1 FROM ctl.run; SELECT 2 FROM ctl.run",
        "SELECT 1 FROM ctl.run;\nDROP TABLE ctl.run",
        "SELECT 1 FROM ctl.run; /* hidden */ UPDATE ctl.run SET status = 'x'",
    ],
)
def test_more_than_one_statement_is_refused(sql: str) -> None:
    assert "exactly one statement" in rejected(sql)


def test_comments_cannot_hide_a_statement() -> None:
    # comments are dropped by the parser and never run: what is inside them is inert
    v = check("SELECT run_id FROM ctl.run /* ; DELETE FROM ctl.run */ -- ; DROP TABLE ctl.run")
    assert v.ok and v.sql is not None
    assert "DELETE" not in v.sql and "DROP" not in v.sql
    # but a statement after a line comment's newline is a statement
    assert "exactly one" in rejected("SELECT run_id FROM ctl.run -- x\n; DELETE FROM ctl.run")


def test_empty_and_unparseable_sql_is_refused() -> None:
    assert "empty" in rejected("")
    assert "empty" in rejected("   ")
    assert "exactly one statement may run, got 0" in rejected(";")
    assert "parse" in rejected("SELECT FROM WHERE (((")


# --- only SELECT, nothing that writes, anywhere ------------------------------------------------


@pytest.mark.parametrize(
    ("sql", "says"),
    [
        ("DELETE FROM ctl.run", "DELETE"),
        ("UPDATE ctl.run SET status = 'failed'", "UPDATE"),
        ("INSERT INTO ctl.run (pipeline_id) VALUES ('x')", "INSERT"),
        ("DROP TABLE ctl.run", "DROP"),
        ("CREATE TABLE gold.x AS SELECT * FROM ctl.run", "CREATE"),
        ("ALTER TABLE ctl.run ADD COLUMN x int", "ALTER"),
        ("TRUNCATE ctl.run", "TRUNCATE"),
        ("COPY ctl.run TO STDOUT", "COPY"),
        ("COPY (SELECT * FROM ctl.run) TO '/tmp/x'", "COPY"),
        ("GRANT SELECT ON ctl.run TO public", "GRANT"),
        ("SET statement_timeout = 0", "SET"),
        ("BEGIN", "BEGIN"),
        ("EXPLAIN SELECT * FROM ctl.run", "command"),
        ("SHOW search_path", "command"),
        ("CALL ctl.do_something()", "command"),
        ("DO $$ BEGIN DELETE FROM ctl.run; END $$", "command"),
        ("VALUES (1)", "only a SELECT"),
    ],
)
def test_statements_other_than_select_are_refused(sql: str, says: str) -> None:
    text = rejected(sql)
    assert says.lower() in text.lower()


@pytest.mark.parametrize(
    ("sql", "says"),
    [
        ("WITH d AS (DELETE FROM ctl.run RETURNING run_id) SELECT run_id FROM d", "DELETE"),
        (
            "WITH u AS (UPDATE ctl.run SET status = 'x' RETURNING run_id) SELECT * FROM u",
            "UPDATE",
        ),
        (
            "WITH i AS (INSERT INTO ctl.pipeline (pipeline_id) VALUES ('x') RETURNING 1) "
            "SELECT * FROM i",
            "INSERT",
        ),
        ("SELECT * FROM (WITH d AS (DELETE FROM ctl.run RETURNING *) SELECT * FROM d) s", "DELETE"),
    ],
)
def test_data_changes_inside_ctes_are_refused(sql: str, says: str) -> None:
    text = rejected(sql)
    assert says in text and "including inside WITH" in text


def test_select_into_and_row_locks_are_refused() -> None:
    assert "SELECT INTO" in rejected("SELECT * INTO gold.copy FROM ctl.run")
    for lock in ("FOR UPDATE", "FOR SHARE", "FOR NO KEY UPDATE", "FOR KEY SHARE"):
        assert "FOR UPDATE / FOR SHARE" in rejected(f"SELECT * FROM ctl.run {lock}")


# --- functions ---------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "fn",
    [
        "pg_sleep(10)",
        "PG_SLEEP(10)",
        "pg_sleep_for('5 minutes')",
        "set_config('statement_timeout', '0', false)",
        "current_setting('search_path')",
        "pg_read_file('/etc/passwd')",
        "pg_read_binary_file('/etc/passwd')",
        "pg_ls_dir('.')",
        "lo_import('/etc/passwd')",
        "lo_export(1, '/tmp/x')",
        "dblink('host=x', 'DELETE FROM ctl.run')",
        "dblink_exec('host=x', 'DELETE FROM ctl.run')",
        "pg_terminate_backend(1)",
        "pg_cancel_backend(1)",
        "pg_advisory_lock(1)",
        "pg_try_advisory_lock(1)",
        "txid_current()",
        "pg_current_xact_id()",
        "nextval('ctl.run_run_id_seq')",
        "setval('ctl.run_run_id_seq', 1)",
        "query_to_xml('select * from src.transaction', true, true, '')",
        "table_to_xml('src.transaction', true, true, '')",
        "pg_reload_conf()",
    ],
)
def test_denied_functions_are_refused(fn: str) -> None:
    assert "is not allowed" in rejected(f"SELECT {fn} AS x FROM ctl.run")


def test_a_config_cannot_allow_the_dangerous_functions() -> None:
    # deny_functions adds to a built-in minimum; an empty list does not open pg_sleep or dblink
    for fn in ("pg_sleep(1)", "dblink('x', 'y')", "set_config('a', 'b', false)"):
        v = check_sql(f"SELECT {fn} FROM ctl.run", allow=ALLOW, deny_functions=[], tables=TABLES)
        assert not v.ok and "is not allowed" in v.problems[0]


def test_denied_functions_in_from_and_laterals_are_refused() -> None:
    assert "query_to_xml" in rejected(
        "SELECT q FROM ctl.run r CROSS JOIN LATERAL "
        "query_to_xml('select * from src.transaction', true, true, '') AS q"
    )
    assert "pg_ls_dir" in rejected("SELECT * FROM pg_ls_dir('.') AS f JOIN ctl.run r ON true")


def test_schema_qualified_functions_are_refused() -> None:
    assert "schema-qualified function" in rejected(
        "SELECT gold.mask(client_id) FROM gold.dim_client"
    )
    assert "schema-qualified function" in rejected("SELECT pg_catalog.now() FROM ctl.run")


# --- tables ------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "table",
    [
        "src.transaction",
        "bronze.transaction",
        "silver.client",
        "quarantine.transaction",
        "assist.analysis",
        "gov.audit",
        "stage.x",
        "ctl.column_map",  # ctl tables only as listed
        "ctl.backfill",
    ],
)
def test_tables_outside_the_allow_list_are_refused(table: str) -> None:
    assert f"table {table} is not in the allow-list" in rejected(f"SELECT * FROM {table}")


def test_a_refused_table_inside_a_cte_or_subquery_is_still_refused() -> None:
    assert "silver.client" in rejected(
        "WITH c AS (SELECT * FROM silver.client) SELECT count(*) FROM c"
    )
    assert "src.transaction" in rejected(
        "SELECT run_id FROM ctl.run WHERE run_id IN (SELECT 1 FROM src.transaction)"
    )
    assert "quarantine.transaction" in rejected(
        "SELECT status FROM ctl.run UNION SELECT status FROM quarantine.transaction"
    )


@pytest.mark.parametrize(
    "table",
    [
        "pg_catalog.pg_class",
        "pg_catalog.pg_authid",
        "information_schema.tables",
        "pg_toast.pg_toast_1",
        "pg_temp.x",
    ],
)
def test_system_catalogs_are_refused(table: str) -> None:
    assert "system catalogs are not readable" in rejected(f"SELECT * FROM {table}")


def test_system_catalogs_stay_refused_even_when_listed() -> None:
    # the config refuses such entries; the validator refuses them whatever list it is given
    with pytest.raises(ValueError, match="system catalogs"):
        SqlConfig(allow=["pg_catalog.*"])
    v = check_sql("SELECT * FROM pg_catalog.pg_class", allow=["pg_catalog.*"], tables=None)
    assert not v.ok and "system catalogs" in v.problems[0]


def test_unqualified_tables_are_refused_not_resolved_through_search_path() -> None:
    text = rejected("SELECT * FROM run")
    assert "must be schema-qualified" in text and "search_path" in text
    assert "must be schema-qualified" in rejected("SELECT * FROM pg_class")
    assert "must be schema-qualified" in rejected("SELECT * FROM transaction")
    # a CTE name is not a table
    assert check("WITH run AS (SELECT run_id FROM ctl.run) SELECT run_id FROM run").ok


def test_three_part_names_are_refused() -> None:
    assert "three-part name" in rejected("SELECT * FROM e1bank.ctl.run")


def test_tables_must_exist_when_the_schema_is_known() -> None:
    assert "gold.nope does not exist" in rejected("SELECT * FROM gold.nope")
    assert check("SELECT * FROM gold.nope", tables=None).ok  # no schema: allow-list only


def test_quoted_identifiers_keep_their_case() -> None:
    # "GOLD"."dim_client" is not gold.dim_client in Postgres
    assert "GOLD.dim_client" in rejected('SELECT * FROM "GOLD"."dim_client"')


def test_a_query_that_reads_no_table_is_refused() -> None:
    assert "reads no allowed table" in rejected("SELECT 1 AS one")


def test_every_reason_is_reported() -> None:
    v = check("SELECT pg_sleep(1) FROM src.a JOIN silver.b ON true FOR UPDATE")
    text = "; ".join(v.problems)
    assert "pg_sleep" in text and "src.a" in text and "silver.b" in text and "FOR UPDATE" in text


def test_validate_sql_raises_with_the_problems() -> None:
    with pytest.raises(SqlRejected) as err:
        validate_sql("DELETE FROM ctl.run", allow=ALLOW, tables=TABLES)
    assert err.value.problems and "DELETE" in str(err.value)
