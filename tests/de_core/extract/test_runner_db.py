"""Landing, drift snapshots, extract log and reconciliation on a migrated database."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime

import httpx
import psycopg
import pytest

from de_core.config.models import SchemaDriftPolicy
from de_core.errors import SchemaDriftError
from de_core.extract import SchemaDriftWarning, extract_to_bronze, land_records, record_hash
from de_core.extract.landing import ensure_bronze_table
from de_core.state.migrate import upgrade
from tests.de_core.extract.helpers import cfpb_pages, cfpb_source, fixture_json

pytestmark = pytest.mark.db

KEYS = {"complaint_id": "complaint_id"}


@pytest.fixture
def conn(pg_dsn: str) -> Iterator[psycopg.Connection]:
    upgrade(pg_dsn)
    with psycopg.connect(pg_dsn, autocommit=True) as c:
        yield c


def _new_run(conn: psycopg.Connection) -> int:
    conn.execute(
        "INSERT INTO ctl.pipeline (pipeline_id, version, owner, config_hash) "
        "VALUES ('e1_p2_cfpb', 1, 'hifzan', repeat('0', 64)) ON CONFLICT DO NOTHING"
    )
    row = conn.execute(
        "INSERT INTO ctl.run (pipeline_id, config_hash) VALUES ('e1_p2_cfpb', repeat('0', 64)) "
        "RETURNING run_id"
    ).fetchone()
    assert row is not None
    return int(row[0])


def test_landing_into_bronze_keeps_payload_key_and_audit_columns(conn: psycopg.Connection) -> None:
    run_id = _new_run(conn)
    interval = (datetime(2026, 11, 1, tzinfo=UTC), datetime(2026, 11, 2, tzinfo=UTC))
    records = [hit["_source"] for hit in fixture_json("cfpb_page_1.json")["hits"]["hits"]]
    with conn.transaction():
        ensure_bronze_table(conn, "bronze.cfpb__complaint", list(KEYS))
        n = land_records(
            conn,
            "bronze.cfpb__complaint",
            records,
            key_fields=KEYS,
            run_id=run_id,
            source_ref="cfpb:test",
            interval=interval,
        )
    assert n == 2
    rows = conn.execute(
        "SELECT complaint_id, payload, _run_id, _source_ref, _row_hash, _interval_start "
        "FROM bronze.cfpb__complaint ORDER BY complaint_id"
    ).fetchall()
    assert [r[0] for r in rows] == ["9000001", "9000002"]
    assert rows[0][1] == records[0]
    assert rows[0][2] == run_id
    assert rows[0][3] == "cfpb:test"
    assert rows[0][4] == record_hash(records[0])
    assert rows[0][5] == interval[0]


def test_reconciliation_records_api_total_vs_loaded(conn: psycopg.Connection) -> None:
    run_id = _new_run(conn)
    result = extract_to_bronze(
        conn,
        cfpb_source(httpx.MockTransport(cfpb_pages)),
        run_id=run_id,
        source_name="cfpb",
        entity="complaint",
        bronze_table="bronze.cfpb__complaint",
        key_fields=KEYS,
    )
    assert result.landed == 5
    assert result.matches_source is True
    recon = dict(
        conn.execute(
            "SELECT layer, row_count FROM ctl.reconciliation WHERE run_id = %s", (run_id,)
        ).fetchall()
    )
    assert recon == {"api": 5, "bronze": 5}
    match = conn.execute(
        "SELECT matches_source FROM ctl.reconciliation WHERE run_id = %s AND layer = 'bronze'",
        (run_id,),
    ).fetchone()
    assert match == (True,)
    calls = conn.execute(
        "SELECT page, http_status, rows_returned, source_reported_total, retry_count "
        "FROM ctl.api_extract WHERE run_id = %s ORDER BY page",
        (run_id,),
    ).fetchall()
    assert calls == [(1, 200, 2, 5, 0), (2, 200, 2, 5, 0), (3, 200, 1, 5, 0)]


def test_short_extraction_does_not_match_source(conn: psycopg.Connection) -> None:
    run_id = _new_run(conn)

    def handler(request: httpx.Request) -> httpx.Response:
        body = fixture_json("cfpb_page_1.json")
        body["hits"]["total"]["value"] = 9  # API claims more than it serves
        if request.url.params["frm"] != "0":
            body["hits"]["hits"] = []
        return httpx.Response(200, json=body)

    result = extract_to_bronze(
        conn,
        cfpb_source(httpx.MockTransport(handler)),
        run_id=run_id,
        source_name="cfpb",
        entity="complaint",
        bronze_table="bronze.cfpb__complaint",
        key_fields=KEYS,
    )
    assert result.landed == 2
    assert result.matches_source is False


def test_new_response_field_raises_drift_warning_and_writes_snapshot(
    conn: psycopg.Connection,
) -> None:
    baseline_run = _new_run(conn)
    first = extract_to_bronze(
        conn,
        cfpb_source(httpx.MockTransport(cfpb_pages)),
        run_id=baseline_run,
        source_name="cfpb",
        entity="complaint",
        bronze_table="bronze.cfpb__complaint",
        key_fields=KEYS,
    )
    assert first.drift.baseline

    run_id = _new_run(conn)
    new_field = httpx.MockTransport(
        lambda r: httpx.Response(200, json=fixture_json("cfpb_new_field.json"))
    )
    with pytest.warns(SchemaDriftWarning, match="consumer_consent_provided"):
        result = extract_to_bronze(
            conn,
            cfpb_source(new_field),
            run_id=run_id,
            source_name="cfpb",
            entity="complaint",
            bronze_table="bronze.cfpb__complaint",
            key_fields=KEYS,
        )
    assert result.drift.new == ["consumer_consent_provided"]
    row = conn.execute(
        "SELECT json_type_seen, status, first_seen_run_id FROM ctl.schema_snapshot "
        "WHERE source = 'cfpb' AND entity = 'complaint' "
        "AND field_name = 'consumer_consent_provided'"
    ).fetchone()
    assert row == ("string", "new", run_id)
    expected = conn.execute(
        "SELECT count(*) FROM ctl.schema_snapshot "
        "WHERE status = 'expected' AND last_seen_run_id = %s",
        (run_id,),
    ).fetchone()
    assert expected is not None and expected[0] > 0


def test_fail_policy_rolls_back_the_landed_rows(conn: psycopg.Connection) -> None:
    extract_to_bronze(
        conn,
        cfpb_source(httpx.MockTransport(cfpb_pages)),
        run_id=_new_run(conn),
        source_name="cfpb",
        entity="complaint",
        bronze_table="bronze.cfpb__complaint",
        key_fields=KEYS,
    )
    run_id = _new_run(conn)
    new_field = httpx.MockTransport(
        lambda r: httpx.Response(200, json=fixture_json("cfpb_new_field.json"))
    )
    with pytest.raises(SchemaDriftError):
        extract_to_bronze(
            conn,
            cfpb_source(new_field),
            run_id=run_id,
            source_name="cfpb",
            entity="complaint",
            bronze_table="bronze.cfpb__complaint",
            key_fields=KEYS,
            drift_policy=SchemaDriftPolicy(new_nullable_column="fail"),
        )
    landed = conn.execute(
        "SELECT count(*) FROM bronze.cfpb__complaint WHERE _run_id = %s", (run_id,)
    ).fetchone()
    logged = conn.execute(
        "SELECT count(*) FROM ctl.api_extract WHERE run_id = %s", (run_id,)
    ).fetchone()
    assert landed == (0,)
    assert logged == (0,)
