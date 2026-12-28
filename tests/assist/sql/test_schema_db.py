"""The schema context model-written SQL sees (SPEC 16.2), on the demo database."""

from __future__ import annotations

import uuid
from collections.abc import Iterator

import psycopg
import pytest
from psycopg import sql

from de_assist.config import SqlConfig
from de_assist.sql import schema
from de_assist.sql.schema import SchemaContext, allowed, build_schema, schema_context, short_type
from de_core.inspect.db import read_only
from de_core.inspect.demo import DemoSummary
from de_core.state.migrate import upgrade

pytestmark = pytest.mark.db


@pytest.fixture(scope="module")
def ctx(demo_db: DemoSummary) -> SchemaContext:
    with psycopg.connect(demo_db.dsn, autocommit=True) as conn, read_only(conn):
        return build_schema(conn, SqlConfig(enabled=True))


def test_only_allowed_tables_that_exist(ctx: SchemaContext) -> None:
    names = ctx.names
    assert {"ctl.run", "ctl.step_log", "ctl.pipeline", "ctl.reconciliation"} <= names
    assert {"gold.agg_account_month", "gold.bank_quarter", "gold.dim_client"} <= names
    assert "analytics.run_reliability_daily" in names
    for name in names:
        assert allowed(name, SqlConfig().allow), name
        assert name.split(".")[0] in ("gold", "analytics", "ctl"), name
    assert "ctl.column_map" not in names and "ctl.backfill" not in names
    assert "ctl.match_metrics" not in names  # allowed, but P5 is not deployed in the demo
    assert not any(n.startswith("gold.fact_transaction_20") for n in names)  # partitions
    assert "gold.fact_transaction" in names  # the partitioned parent


def test_columns_types_descriptions_and_pii(ctx: SchemaContext) -> None:
    client = ctx.table("gold.dim_client")
    assert client is not None and client.primary_key == ("client_sk",)
    by_name = {c.name: c for c in client.columns}
    assert by_name["client_id"].pii and by_name["birth_date"].pii and by_name["gender"].pii
    assert not by_name["client_sk"].pii and not by_name["birth_year"].pii
    assert by_name["client_id"].description == "Natural key."  # from e1.catalog
    assert client.description and "Client dimension" in client.description
    assert ctx.pii("gold.dim_client") == {"client_id", "birth_date", "gender"}
    run = ctx.table("ctl.run")
    assert run is not None and not run.pii_columns
    status = next(c for c in run.columns if c.name == "status")
    assert status.type == "text" and "succeeded" in (status.description or "")
    assert run.rows_estimate is not None and run.rows_estimate >= 1
    mart = ctx.table("analytics.run_reliability_daily")
    assert mart is not None and "recipe run_reliability_daily" in (mart.description or "")


def test_keys_and_join_hints(ctx: SchemaContext) -> None:
    steps = ctx.table("ctl.step_log")
    assert steps is not None and "run_id -> ctl.run.run_id" in steps.joins
    agg = ctx.table("gold.agg_account_month")
    assert agg is not None
    assert agg.primary_key == ("account_sk", "month_start")
    assert "account_sk -> gold.dim_account.account_sk" in agg.joins
    assert "_run_id -> ctl.run.run_id" in agg.joins


def test_text_is_compact_and_deterministic(ctx: SchemaContext, demo_db: DemoSummary) -> None:
    text = ctx.text()
    assert "gold.dim_client (~" in text
    assert "  client_id bigint PII -- Natural key." in text
    assert "timestamptz" in text and "timestamp with time zone" not in text
    assert "Every analytics.* mart starts with the standard columns" in text
    with psycopg.connect(demo_db.dsn, autocommit=True) as conn, read_only(conn):
        again = build_schema(conn, SqlConfig(enabled=True))
    assert again.text() == text and again.sha256 == ctx.sha256
    d = ctx.as_dict()
    assert d["text"] == text and {t["name"] for t in d["tables"]} == ctx.names


def test_short_type() -> None:
    assert short_type("timestamp with time zone") == "timestamptz"
    assert short_type("character(64)") == "char(64)"
    assert short_type("character varying(10)") == "varchar(10)"
    assert short_type("numeric(14,2)") == "numeric(14,2)"


def test_listed_layers_bring_their_pii_from_the_column_map(demo_db: DemoSummary) -> None:
    cfg = SqlConfig(allow=[*SqlConfig().allow, "quarantine.*", "silver.*"])
    with psycopg.connect(demo_db.dsn, autocommit=True) as conn, read_only(conn):
        ctx = build_schema(conn, cfg)
    # ctl.column_map: client.birth_date / gender from birth_number; transaction.account
    assert {"birth_date", "gender"} <= ctx.pii("silver.client")
    assert "birth_number" not in ctx.pii("silver.client")  # a source name, not silver's
    assert ctx.pii("quarantine.transaction") == {"account"}  # only columns the table has
    # a silver table e1.catalog does not describe: its columns from the column map
    fdic = ctx.table("silver.bank_institution")
    assert fdic is not None
    assert any((c.description or "").startswith("From ") for c in fdic.columns)


def test_the_context_is_cached_per_config_and_database(demo_db: DemoSummary) -> None:
    cfg = SqlConfig(enabled=True)
    with psycopg.connect(demo_db.dsn, autocommit=True) as conn, read_only(conn):
        first = schema_context(conn, cfg)
        assert schema_context(conn, cfg) is first
        assert schema_context(conn, cfg, refresh=True) is not first
        other = schema_context(conn, SqlConfig(allow=["ctl.run"]))
        assert other.names == {"ctl.run"}
        never = SqlConfig(allow=["ctl.run"], schema_ttl_s=0)
        assert schema_context(conn, never) is not schema_context(conn, never)
    schema.clear_cache()


@pytest.fixture
def reader(pg_dsn: str) -> Iterator[tuple[str, str]]:
    """A migrated database and a login role that may read ctl.run and nothing else."""
    upgrade(pg_dsn)
    role = f"t_reader_{uuid.uuid4().hex[:8]}"
    with psycopg.connect(pg_dsn, autocommit=True) as c:
        c.execute(
            sql.SQL("CREATE ROLE {} LOGIN PASSWORD {}").format(
                sql.Identifier(role), sql.Literal(role)
            )
        )
        c.execute(sql.SQL("GRANT USAGE ON SCHEMA ctl, gold TO {}").format(sql.Identifier(role)))
        c.execute(sql.SQL("GRANT SELECT ON ctl.run TO {}").format(sql.Identifier(role)))
    base, _, db = pg_dsn.rpartition("/")
    scheme, _, rest = base.partition("://")
    host = rest.split("@", 1)[-1]
    try:
        yield pg_dsn, f"{scheme}://{role}:{role}@{host}/{db}"
    finally:
        with psycopg.connect(pg_dsn, autocommit=True) as c:
            c.execute(sql.SQL("DROP OWNED BY {}").format(sql.Identifier(role)))
            c.execute(sql.SQL("DROP ROLE {}").format(sql.Identifier(role)))


def test_tables_the_read_role_cannot_select_are_not_in_the_context(
    reader: tuple[str, str],
) -> None:
    _, role_dsn = reader
    with psycopg.connect(role_dsn, autocommit=True) as conn, read_only(conn):
        ctx = build_schema(conn, SqlConfig(enabled=True))
    assert ctx.names == {"ctl.run"}
