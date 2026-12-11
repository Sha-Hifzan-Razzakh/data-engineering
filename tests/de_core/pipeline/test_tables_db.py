"""Tables are created from config idempotently and evolved additively."""

from __future__ import annotations

from collections.abc import Iterator

import psycopg
import pytest

from de_core.config import parse_config
from de_core.errors import SchemaDriftError
from de_core.metadata.discovery import read_columns
from de_core.pipeline.tables import ensure_pipeline_tables
from de_core.state.migrate import upgrade
from tests.de_core.pipeline.helpers import CFPB_PIPELINE, load_cfpb

pytestmark = pytest.mark.db


@pytest.fixture
def conn(pg_dsn: str) -> Iterator[psycopg.Connection]:
    upgrade(pg_dsn)
    with psycopg.connect(pg_dsn, autocommit=True) as c:
        yield c


def test_tables_ensured_idempotently(conn: psycopg.Connection) -> None:
    cfg = load_cfpb().config
    first = ensure_pipeline_tables(conn, cfg)
    assert sorted(first[0].created) == sorted(
        ["bronze.cfpb__complaint", "silver.complaint", "quarantine.complaint", "stage.complaint"]
    )
    second = ensure_pipeline_tables(conn, cfg)
    assert second[0].created == [] and second[0].columns_added == {}
    silver = {c.name: c for c in read_columns(conn, "silver", "complaint")}
    assert silver["complaint_id"].nullable is False
    assert silver["tags"].data_type == "text[]"
    assert silver["state"].data_type == "character(2)"
    quarantine = {c.name for c in read_columns(conn, "quarantine", "complaint")}
    assert {"rule_id", "reason", "status", "payload", "date_received"} <= quarantine
    for fn in ("try_date", "try_bigint", "try_numeric", "try_timestamptz"):
        row = conn.execute(
            "SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace "
            "WHERE n.nspname = 'stage' AND p.proname = %s",
            (fn,),
        ).fetchone()
        assert row == (1,)


def _variant(extra_column: str = "", retype_state: bool = False) -> str:
    text = CFPB_PIPELINE.read_text()
    if extra_column:
        text = text.replace("    checks:\n", f"      - {extra_column}\n    checks:\n", 1)
    if retype_state:
        text = text.replace("target: state, type: char(2)", "target: state, type: text")
    return text


def test_new_config_column_is_added(conn: psycopg.Connection) -> None:
    ensure_pipeline_tables(conn, load_cfpb().config)
    changed = parse_config(_variant("{source: company, target: company_raw, type: text}")).config
    report = ensure_pipeline_tables(conn, changed)[0]
    assert report.columns_added == {
        "silver.complaint": ["company_raw"],
        "quarantine.complaint": ["company_raw"],
    }
    assert "company_raw" in {c.name for c in read_columns(conn, "silver", "complaint")}
    # staging is transient: rebuilt to the new column list
    assert "stage.complaint" in report.created


def test_retyped_column_fails_by_policy(conn: psycopg.Connection) -> None:
    ensure_pipeline_tables(conn, load_cfpb().config)
    with pytest.raises(SchemaDriftError, match="state: config text, table character\\(2\\)"):
        ensure_pipeline_tables(conn, parse_config(_variant(retype_state=True)).config)
