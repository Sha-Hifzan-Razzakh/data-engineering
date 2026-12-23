"""Running model-written SQL (SPEC 16.4): read-only, capped, PII masked, JSON-safe, stamped."""

from __future__ import annotations

import hashlib
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any

import psycopg
import pytest

import de_assist.sql.executor as executor
from de_assist.config import SqlConfig
from de_assist.data.executor import CatalogQueryRunner
from de_assist.data.masking import MASK
from de_assist.sql import FREE_SQL
from de_assist.sql.executor import FreeSqlRunner, run_sql, run_validated
from de_assist.sql.schema import schema_context
from de_assist.sql.validate import SqlRejected, ValidatedSql
from de_core.inspect.db import read_only
from de_core.inspect.demo import DemoSummary
from de_core.state.migrate import upgrade

pytestmark = pytest.mark.db

ON = SqlConfig(enabled=True)


@pytest.fixture
def conn(demo_db: DemoSummary) -> Iterator[psycopg.Connection[Any]]:
    with psycopg.connect(demo_db.dsn, autocommit=True) as c:
        yield c


def _scalar(conn: psycopg.Connection[Any], query: str) -> Any:
    row = conn.execute(query.encode()).fetchone()
    return None if row is None else row[0]


# --- the result --------------------------------------------------------------------------------


def test_a_result_like_the_named_queries(conn: psycopg.Connection[Any]) -> None:
    r = run_sql(
        conn,
        "select pipeline_id, status, count(*) as runs, max(ended_at) as last_end "
        "from ctl.run group by 1, 2 order by 1, 2",
        config=ON,
        question="runs by status?",
    )
    assert r.name == FREE_SQL and r.generated and r.generated_sql
    assert r.columns == ("pipeline_id", "status", "runs", "last_end")
    assert r.rows[0][:3] == ("e1_p1_core_banking", "failed", 1)
    assert isinstance(r.rows[0][2], int) and isinstance(r.rows[0][3], str)  # JSON-safe
    assert r.params["question"] == "runs by status?" and r.params["sql"] == r.generated_sql
    assert r.params["tables"] == ["ctl.run"] and r.params["limit"] == 500
    assert r.params["masked"] == [] and "as_of" not in r.params
    assert r.sql_sha256 == hashlib.sha256(r.generated_sql.encode()).hexdigest()
    assert r.row_count == len(r.rows) and not r.truncated and r.missing_sources == ()
    # analysed_at is the database's clock; data_as_of the latest ended run
    latest = _scalar(conn, "SELECT max(ended_at) FROM ctl.run")
    assert r.as_of.data_as_of == latest and r.as_of.analysed_at.tzinfo is not None
    assert r.as_of.business_as_of is None and r.as_of.run_ids == ()


def test_numerics_are_numbers_and_the_limit_truncates(conn: psycopg.Connection[Any]) -> None:
    r = run_sql(
        conn,
        "SELECT run_id, round(rows_written::numeric / 3, 2) AS third FROM ctl.run ORDER BY run_id",
        config=SqlConfig(enabled=True, limit=3),
    )
    assert r.row_count == 3 and r.truncated
    assert all(isinstance(row[1], int | float) for row in r.rows)
    assert r.as_of.run_ids == (3, 2, 1)  # an output run_id column: those runs, newest first


def test_the_stamp_takes_the_oldest_table_and_business_time(conn: psycopg.Connection[Any]) -> None:
    r = run_sql(
        conn,
        "SELECT a.month_start, count(DISTINCT a.account_sk) AS accounts, max(r.run_id) AS run_id "
        "FROM gold.agg_account_month a JOIN ctl.run r ON r.run_id = a._run_id "
        "GROUP BY a.month_start ORDER BY a.month_start",
        config=ON,
    )
    gold = _scalar(conn, "SELECT max(_updated_at) FROM gold.agg_account_month")
    runs = _scalar(
        conn,
        "SELECT max(ended_at) FROM ctl.run WHERE run_id IN "
        "(SELECT DISTINCT _run_id FROM gold.agg_account_month)",
    )
    assert r.as_of.data_as_of == min(gold, runs)
    assert r.as_of.business_as_of == datetime(2021, 5, 1, tzinfo=UTC)  # the latest month_start
    assert r.as_of.run_ids  # from the run_id output column


def test_as_of_limits_the_stamp(conn: psycopg.Connection[Any]) -> None:
    first_end = _scalar(conn, "SELECT min(ended_at) FROM ctl.run")
    r = run_sql(conn, "SELECT count(*) AS runs FROM ctl.run", config=ON, as_of=first_end)
    assert r.as_of.data_as_of == first_end
    assert r.params["as_of"] == first_end.astimezone(UTC).isoformat()


def test_quarter_is_business_time(conn: psycopg.Connection[Any]) -> None:
    r = run_sql(
        conn, "SELECT quarter, count(*) AS banks FROM gold.bank_quarter GROUP BY 1", config=ON
    )
    assert r.as_of.business_as_of == datetime(2024, 3, 31, tzinfo=UTC)


# --- PII ---------------------------------------------------------------------------------------


def test_pii_columns_are_masked_through_their_lineage(conn: psycopg.Connection[Any]) -> None:
    r = run_sql(
        conn,
        "SELECT client_sk, client_id, gender, birth_year FROM gold.dim_client ORDER BY client_sk",
        config=ON,
    )
    assert r.params["masked"] == ["client_id", "gender"]
    for row in r.rows:
        assert row[1] == MASK and row[2] in (MASK, None) and row[3] != MASK


@pytest.mark.parametrize(
    ("sql", "masked"),
    [
        ("SELECT client_id AS who FROM gold.dim_client", ["who"]),  # renamed
        ("SELECT max(client_id) AS top FROM gold.dim_client", ["top"]),  # inside an aggregate
        ("SELECT client_id::text || '' AS x FROM gold.dim_client", ["x"]),  # an expression
        (
            "WITH c AS (SELECT client_id AS cid FROM gold.dim_client) SELECT c.cid AS v FROM c",
            ["v"],
        ),
        ("SELECT (SELECT max(gender) FROM gold.dim_client) AS g FROM ctl.run LIMIT 1", ["g"]),
        ("SELECT * FROM gold.dim_client", ["client_id", "birth_date", "gender"]),
        # a count of PII values is not a PII value
        ("SELECT count(DISTINCT client_id) AS clients FROM gold.dim_client", []),
        (
            "SELECT gender IS NULL AS unknown, count(*) AS n FROM gold.dim_client GROUP BY 1",
            ["unknown"],
        ),
        (
            "SELECT a.account_sk, c.client_sk FROM gold.dim_account a "
            "JOIN gold.dim_client c ON c.client_sk = a.owner_client_sk",
            [],
        ),
    ],
)
def test_lineage_cases(conn: psycopg.Connection[Any], sql: str, masked: list[str]) -> None:
    r = run_sql(conn, sql, config=ON)
    assert r.params["masked"] == masked
    for name in masked:
        i = r.columns.index(name)
        assert all(row[i] in (MASK, None) for row in r.rows)


def test_untraceable_outputs_are_masked_by_name(
    conn: psycopg.Connection[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("lineage unavailable")

    monkeypatch.setattr(executor, "lineage", broken)
    r = run_sql(
        conn, "SELECT client_id, client_id AS other, client_sk FROM gold.dim_client", config=ON
    )
    # by name: client_id is a PII column name of gold.dim_client; "other" cannot be told apart
    assert r.params["masked"] == ["client_id"]
    # two outputs with one name are matched by name too, even with lineage
    monkeypatch.undo()
    r = run_sql(
        conn,
        "SELECT c.client_id, a.account_sk AS client_id FROM gold.dim_client c "
        "JOIN gold.dim_account a ON a.owner_client_sk = c.client_sk",
        config=ON,
    )
    assert r.params["masked"] == ["client_id", "client_id"]


def test_show_pii_shows_the_values(demo_db: DemoSummary) -> None:
    runner = FreeSqlRunner(CatalogQueryRunner(demo_db.dsn, show_pii=True), ON)
    r = runner.run("SELECT client_id FROM gold.dim_client WHERE client_sk > 0 ORDER BY 1")
    assert r.params["masked"] == [] and all(isinstance(row[0], int) for row in r.rows)


@pytest.fixture
def warehouse(pg_dsn: str) -> str:
    """A migrated database with an API-layout quarantine table (JSON payload) and its PII."""
    upgrade(pg_dsn)
    with psycopg.connect(pg_dsn, autocommit=True) as c:
        c.execute(
            "INSERT INTO ctl.pipeline (pipeline_id, version, owner, config_hash) VALUES"
            " ('t_crm', 1, 't', repeat('0', 64));"
            " INSERT INTO ctl.pipeline_entity (pipeline_id, entity, source_table, bronze,"
            " load_type, primary_key, quarantine_table) VALUES"
            " ('t_crm', 'lead', 'lead', 'bronze.t_lead', 'full', '{id}', 'quarantine.t_lead');"
            " INSERT INTO ctl.column_map (pipeline_id, entity, ordinal, source_columns,"
            " target_column, is_pii) VALUES ('t_crm', 'lead', 1, '{email_raw}', 'email', true);"
            " CREATE TABLE quarantine.t_lead (lead_id bigint, email text, rule_id text,"
            " payload jsonb);"
            " INSERT INTO quarantine.t_lead VALUES (1, 'a@example.com', 'L01',"
            ' \'{"email_raw": "a@example.com", "source": "web"}\')'
        )
    return pg_dsn


def test_quarantine_pii_and_json_keys_when_listed(warehouse: str) -> None:
    cfg = SqlConfig(enabled=True, allow=[*SqlConfig().allow, "quarantine.*"])
    with psycopg.connect(warehouse, autocommit=True) as conn:
        r = run_sql(conn, "SELECT lead_id, email, payload FROM quarantine.t_lead", config=cfg)
    assert r.params["masked"] == ["email"]
    lead_id, email, payload = r.rows[0]
    assert lead_id == 1 and email == MASK
    assert payload == {"email_raw": MASK, "source": "web"}  # a source name inside the payload
    with psycopg.connect(warehouse, autocommit=True) as conn, pytest.raises(SqlRejected):
        run_sql(conn, "SELECT email FROM quarantine.t_lead", config=ON)  # not listed by default


# --- refusals and the guards -------------------------------------------------------------------


def test_rejected_sql_never_reaches_the_database(conn: psycopg.Connection[Any]) -> None:
    with pytest.raises(SqlRejected) as err:
        run_sql(conn, "SELECT * FROM src.transaction", config=ON)
    assert "src.transaction" in str(err.value)
    with pytest.raises(SqlRejected, match="does not exist"):
        run_sql(conn, "SELECT * FROM gold.not_there", config=ON)


def test_database_errors_come_through(conn: psycopg.Connection[Any]) -> None:
    with pytest.raises(psycopg.errors.UndefinedColumn):
        run_sql(conn, "SELECT no_such_column FROM ctl.run", config=ON)


def test_the_read_only_transaction_blocks_writes_even_without_validation(
    conn: psycopg.Connection[Any],
) -> None:
    """Were the validator bypassed, the database itself refuses: the statement runs in a
    READ ONLY transaction that is always rolled back."""
    with read_only(conn):
        ctx = schema_context(conn, ON)
    before = _scalar(conn, "SELECT last_value FROM ctl.run_run_id_seq")
    nextval = ValidatedSql(sql="SELECT nextval('ctl.run_run_id_seq') AS n", tables=("ctl.run",))
    with pytest.raises(psycopg.errors.ReadOnlySqlTransaction):
        run_validated(conn, nextval, schema=ctx)
    assert _scalar(conn, "SELECT last_value FROM ctl.run_run_id_seq") == before
    runs = _scalar(conn, "SELECT count(*) FROM ctl.run")
    with read_only(conn), pytest.raises(psycopg.errors.ReadOnlySqlTransaction):
        conn.execute("DELETE FROM ctl.run")
    # a data-changing CTE cannot even be wrapped: the database refuses it as a subquery
    delete = ValidatedSql(
        sql="WITH d AS (DELETE FROM ctl.run RETURNING run_id) SELECT run_id FROM d",
        tables=("ctl.run",),
    )
    with pytest.raises(psycopg.Error):
        run_validated(conn, delete, schema=ctx)
    assert _scalar(conn, "SELECT count(*) FROM ctl.run") == runs


def test_the_statement_timeout_applies(conn: psycopg.Connection[Any]) -> None:
    with read_only(conn):
        ctx = schema_context(conn, ON)
    slow = ValidatedSql(
        sql="SELECT count(*) AS n FROM generate_series(1, 200000000) AS g, ctl.pipeline AS p",
        tables=("ctl.pipeline",),
    )
    with pytest.raises(psycopg.errors.QueryCanceled):
        run_validated(conn, slow, schema=ctx, timeout="200ms")


def test_the_runner_reads_through_the_query_runner(demo_db: DemoSummary) -> None:
    qr = CatalogQueryRunner(demo_db.dsn, timeout="5s")
    runner = FreeSqlRunner(qr, ON)
    assert "ctl.run" in runner.schema().names
    check = runner.check("SELECT status FROM ctl.run")
    assert check.ok and check.tables == ("ctl.run",)
    assert not runner.check("SELECT * FROM silver.client").ok
    r = runner.run("SELECT count(*) AS runs FROM ctl.run", question="how many runs?")
    assert r.rows == ((14,),) and r.params["question"] == "how many runs?"
