"""Databases for the query tests.

``demo``: the Inspector demo database (P1 runs with a failure, a resume, a skip, quarantine,
a backfill and a gold rebuild; P2 FDIC), built once per session by running the real engine,
as ``tests/de_core/inspect/conftest.py`` does. ``warehouse``: a fresh migrated database with the
P2 and P5 gold DDL and a few hand-written rows, for the tables the demo never fills.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path

import psycopg
import pytest
from psycopg import sql

from de_core.inspect.demo import DemoSummary, build_demo
from de_core.inspect.settings import default_repo_root
from de_core.state.migrate import upgrade
from de_core.validate.quarantine import QUARANTINE_COLUMNS

REPO = Path(__file__).resolve().parents[3]
GOLD_DDL = (
    "sql/e1/p2/gold/ddl/002_agg_complaint_month.sql",
    "sql/e1/p2/gold/ddl/020_bank_quarter.sql",
    "sql/e1/p2/gold/ddl/031_agg_dubai_mortgage_month.sql",
    "sql/e1/p5/ddl/030_golden_records.sql",
)
T0 = datetime(2026, 12, 1, 8, 0, tzinfo=UTC)
CONFIG_HASH = "0" * 64


@pytest.fixture(scope="session")
def demo(pg_server_dsn: str) -> Iterator[DemoSummary]:
    name = f"t_assist_{uuid.uuid4().hex[:8]}"
    with psycopg.connect(pg_server_dsn, autocommit=True) as conn:
        conn.execute(
            sql.SQL("CREATE DATABASE {} ENCODING 'UTF8' TEMPLATE template0").format(
                sql.Identifier(name)
            )
        )
    base, _, _ = pg_server_dsn.rpartition("/")
    try:
        yield build_demo(f"{base}/{name}", repo_root=default_repo_root())
    finally:
        with psycopg.connect(pg_server_dsn, autocommit=True) as conn:
            conn.execute(
                sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name))
            )


@pytest.fixture
def conn(demo: DemoSummary) -> Iterator[psycopg.Connection]:
    """An autocommit connection to the demo database (run_query opens the read-only block)."""
    with psycopg.connect(demo.dsn, autocommit=True) as c:
        yield c


def _engine_quarantine_ddl(table: str, payload: str) -> str:
    cols = ", ".join(f"{n} {t}" for n, t in QUARANTINE_COLUMNS)
    return f"CREATE TABLE {table} ({payload}, {cols})"


WAREHOUSE_SQL = f"""
INSERT INTO ctl.pipeline (pipeline_id, version, owner, config_hash) VALUES
    ('e1_p2_cfpb', 1, 'test', '{CONFIG_HASH}'),
    ('e1_p5_match', 1, 'test', '{CONFIG_HASH}'),
    ('t_crm', 1, 'test', '{CONFIG_HASH}');
INSERT INTO ctl.pipeline_entity
    (pipeline_id, entity, source_table, bronze, load_type, primary_key, quarantine_table) VALUES
    ('t_crm', 'client', 'client', 'bronze.t_client', 'full', '{{id}}', 'quarantine.t_client'),
    ('t_crm', 'lead', 'lead', 'bronze.t_lead', 'full', '{{id}}', 'quarantine.t_lead'),
    ('t_crm', 'note', 'note', 'bronze.t_note', 'full', '{{id}}', 'quarantine.t_note');
INSERT INTO ctl.column_map
    (pipeline_id, entity, ordinal, source_columns, target_column, is_pii) VALUES
    ('t_crm', 'client', 1, '{{client_id}}', 'client_id', false),
    ('t_crm', 'client', 2, '{{birth_number}}', 'birth_date', true),
    ('t_crm', 'lead', 1, '{{email}}', 'email', true);
{_engine_quarantine_ddl("quarantine.t_client", "client_id bigint, birth_number text")};
CREATE TABLE quarantine.t_lead (
    lead_id bigint, email text, rule_id text NOT NULL, reason text NOT NULL,
    status text NOT NULL DEFAULT 'open', resolved_run_id bigint, _run_id bigint NOT NULL,
    _ingested_at timestamptz NOT NULL DEFAULT now(), payload jsonb
);
"""


@pytest.fixture
def warehouse(pg_dsn: str) -> Iterator[tuple[str, dict[str, int]]]:
    """Migrated database with P2/P5 gold tables, a few runs and rows; yields (dsn, run ids)."""
    upgrade(pg_dsn)
    runs: dict[str, int] = {}
    with psycopg.connect(pg_dsn, autocommit=True) as c:
        for ddl in GOLD_DDL:
            c.execute((REPO / ddl).read_text(encoding="utf-8").encode())
        c.execute(WAREHOUSE_SQL.encode())
        for key, pid, day, status in (
            ("cfpb1", "e1_p2_cfpb", 1, "succeeded"),
            ("cfpb2", "e1_p2_cfpb", 3, "succeeded"),
            ("match1", "e1_p5_match", 2, "succeeded"),
            ("match2", "e1_p5_match", 4, "failed"),
            ("crm1", "t_crm", 2, "succeeded"),
        ):
            row = c.execute(
                "INSERT INTO ctl.run (pipeline_id, config_hash, started_at, ended_at, status,"
                " return_code) VALUES (%s, %s, %s + make_interval(days => %s),"
                " %s + make_interval(days => %s, mins => 5), %s, %s) RETURNING run_id",
                (pid, CONFIG_HASH, T0, day, T0, day, status, 0 if status == "succeeded" else 4),
            ).fetchone()
            assert row is not None
            runs[key] = int(row[0])
        c.execute(
            "INSERT INTO gold.agg_complaint_month (counterparty_sk, product, month_start,"
            " complaint_count, timely_pct, disputed_count, with_narrative_count, _run_id,"
            " _updated_at) VALUES"
            " (1, 'Mortgage', '2024-10-01', 3, 100.00, 1, 2, %(r1)s, %(t1)s),"
            " (2, 'Mortgage', '2024-10-01', 1, 0.00, 0, 1, %(r1)s, %(t1)s),"
            " (1, 'Mortgage', '2024-11-01', 2, 50.00, 0, 0, %(r2)s, %(t2)s),"
            " (1, 'Credit card', '2024-11-01', 5, NULL, 2, 5, %(r2)s, %(t2)s)",
            {
                "r1": runs["cfpb1"],
                "r2": runs["cfpb2"],
                "t1": datetime(2026, 12, 2, 9, tzinfo=UTC),
                "t2": datetime(2026, 12, 4, 9, tzinfo=UTC),
            },
        )
        c.execute(
            "INSERT INTO gold.agg_dubai_mortgage_month (area_name, month_start, mortgage_count,"
            " mortgage_value_aed, avg_mortgage_value_aed, sales_count, mortgage_to_sales_ratio,"
            " _run_id) VALUES ('Marsa Dubai', '2024-09-01', 4, 8000000.00, 2000000.00, 10,"
            " 0.4000, %(r)s), ('Business Bay', '2024-09-01', 2, 3000000.50, 1500000.25, 0,"
            " NULL, %(r)s)",
            {"r": runs["cfpb2"]},
        )
        c.execute(
            "INSERT INTO ctl.match_metrics (run_id, metric, value, previous_value, breached)"
            " VALUES (%(m1)s, 'precision', 0.97, NULL, false),"
            " (%(m1)s, 'candidate_pairs', 120, NULL, false),"
            " (%(m2)s, 'precision', 0.81, 0.97, true),"
            " (%(m2)s, 'candidate_pairs', 140, 120, false)",
            {"m1": runs["match1"], "m2": runs["match2"]},
        )
        c.execute(
            "INSERT INTO quarantine.t_client (client_id, birth_number, rule_id, reason,"
            " failed_rules, run_id, quarantined_at) VALUES"
            " (7, '706213', 't_crm.C01', 'BAD_BIRTH_NUMBER', '{t_crm.C01,t_crm.C02}', %(r)s,"
            " %(t)s), (8, NULL, 't_crm.C02', 'MISSING', '{t_crm.C02}', %(r)s, %(t)s)",
            {"r": runs["crm1"], "t": T0.replace(day=3)},
        )
        c.execute(
            "INSERT INTO quarantine.t_lead (lead_id, email, rule_id, reason, _run_id,"
            " _ingested_at, payload) VALUES (1, 'a@example.com', 't_crm.L01', 'BAD_EMAIL',"
            ' %(r)s, %(t)s, \'{"email": "a@example.com", "source": "web"}\')',
            {"r": runs["crm1"], "t": T0.replace(day=3)},
        )
    yield pg_dsn, runs
