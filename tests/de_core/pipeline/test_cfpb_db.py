"""CFPB end to end on Postgres, offline: bulk first load, rolling API re-pull, gold."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any

import psycopg
import pytest

from de_core.errors import ConfigError, ReturnCode
from de_core.pipeline import build_gold, run_entity
from de_core.state.migrate import upgrade
from tests.de_core.pipeline.helpers import CfpbReplay, api_records, load_cfpb

pytestmark = pytest.mark.db

INTERVAL = (datetime(2024, 11, 30, 2, tzinfo=UTC), datetime(2024, 12, 1, 2, tzinfo=UTC))


@pytest.fixture
def conn(pg_dsn: str) -> Iterator[psycopg.Connection]:
    upgrade(pg_dsn)
    with psycopg.connect(pg_dsn, autocommit=True) as c:
        yield c


def _bulk(conn: psycopg.Connection, replay: CfpbReplay | None = None) -> Any:
    return run_entity(
        conn, load_cfpb(), "complaint", mode="bulk", transport=(replay or CfpbReplay()).transport
    )


def _api(conn: psycopg.Connection, replay: CfpbReplay | None = None) -> Any:
    return run_entity(
        conn,
        load_cfpb(),
        "complaint",
        mode="api",
        interval=INTERVAL,
        transport=(replay or CfpbReplay()).transport,
        sleep=lambda _: None,
    )


def _silver(conn: psycopg.Connection) -> dict[int, dict[str, Any]]:
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        rows = cur.execute("SELECT * FROM silver.complaint ORDER BY complaint_id").fetchall()
    return {int(r["complaint_id"]): r for r in rows}


def _fact(conn: psycopg.Connection) -> dict[int, dict[str, Any]]:
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        rows = cur.execute("SELECT * FROM gold.fact_complaint ORDER BY complaint_id").fetchall()
    return {int(r["complaint_id"]): r for r in rows}


def test_first_load_from_zip(conn: psycopg.Connection) -> None:
    result = _bulk(conn)
    assert result.return_code == ReturnCode.SUCCESS
    assert result.landed == 5 and result.merged == 5 and result.quarantined == 0
    silver = _silver(conn)
    assert sorted(silver) == [101, 102, 103, 104, 105]
    narrative = silver[102]
    assert narrative["date_received"].isoformat() == "2024-11-03"  # MM/DD/YYYY parsed
    assert narrative["has_narrative"] is True
    assert narrative["narrative"].endswith("They never fixed it.")
    assert narrative["tags"] == ["Older American", "Servicemember"]
    assert narrative["timely_response"] is True and narrative["consumer_disputed"] is False
    assert silver[101]["consumer_disputed"] is None  # N/A
    assert silver[101]["has_narrative"] is False and silver[101]["narrative"] is None
    assert silver[103]["sub_issue"] is None and silver[103]["zip_code"] is None
    assert silver[104]["company_response"] == "In progress"
    run = conn.execute(
        "SELECT status, return_code, rows_read, rows_written FROM ctl.run WHERE run_id = %s",
        (result.run_id,),
    ).fetchone()
    assert run == ("succeeded", 0, 5, 5)
    recon = dict(
        conn.execute(
            "SELECT layer, row_count FROM ctl.reconciliation WHERE run_id = %s", (result.run_id,)
        ).fetchall()
    )
    assert recon == {"file": 5, "bronze": 5, "silver": 5, "quarantine": 0}
    steps = conn.execute(
        "SELECT step FROM ctl.step_log WHERE run_id = %s ORDER BY step_no", (result.run_id,)
    ).fetchall()
    assert [s[0] for s in steps] == ["extract", "silver"]


def test_changed_company_response_within_30_days_updates_silver_and_gold(
    conn: psycopg.Connection,
) -> None:
    _bulk(conn)
    _, code = build_gold(conn, load_cfpb())
    assert code == ReturnCode.SUCCESS
    before = _fact(conn)
    assert before[104]["company_response"] == "In progress"
    assert before[104]["counterparty_sk"] == -1

    replay = CfpbReplay()
    result = _api(conn, replay)
    assert result.return_code == ReturnCode.SUCCESS
    # 30-day window before the interval end, in 7-day slices with a 1-day overlap
    windows = [
        (r.url.params["date_received_min"], r.url.params["date_received_max"])
        for r in replay.requests
    ]
    assert windows[0] == ("2024-11-01", "2024-11-08")
    assert windows[-1][1] == "2024-12-01"
    assert result.landed == 3
    assert result.merged == 3  # 104 changed, 106 and 107 new
    silver = _silver(conn)
    assert silver[104]["company_response"] == "Closed with explanation"
    assert silver[104]["_run_id"] == result.run_id
    assert silver[101]["_run_id"] != result.run_id  # untouched rows keep their run
    assert silver[106]["tags"] == ["Servicemember"]  # JSON array flattened to text[]
    assert silver[106]["narrative"] == "The account on my report is not mine."  # field_map
    assert silver[107]["timely_response"] is False

    _, code = build_gold(conn, load_cfpb())
    assert code == ReturnCode.SUCCESS
    after = _fact(conn)
    assert sorted(after) == [101, 102, 103, 104, 105, 106, 107]
    assert after[104]["company_response"] == "Closed with explanation"
    assert after[104]["date_received_sk"] == 20241120 and after[104]["days_to_send"] == 1
    assert after[101]["_run_id"] == before[101]["_run_id"]  # unchanged fact rows untouched
    agg = {
        (r[0], r[1].isoformat()): r[2:]
        for r in conn.execute(
            "SELECT product, month_start, complaint_count, timely_pct, with_narrative_count "
            "FROM gold.agg_complaint_month ORDER BY 1, 2"
        ).fetchall()
    }
    # Checking or savings: 101 (Yes), 104 (Yes), 107 (No) in November 2024
    count, timely_pct, narratives = agg[("Checking or savings account", "2024-11-01")]
    assert count == 3 and float(timely_pct) == pytest.approx(66.67) and narratives == 0


def test_bulk_rerun_changes_zero_rows(conn: psycopg.Connection) -> None:
    _bulk(conn)
    again = run_entity(
        conn,
        load_cfpb(),
        "complaint",
        mode="bulk",
        transport=CfpbReplay().transport,
        allow_bulk_reload=True,
    )
    assert again.landed == 5 and again.merged == 0


def test_bulk_into_loaded_silver_needs_the_flag(conn: psycopg.Connection) -> None:
    _bulk(conn)
    with pytest.raises(ConfigError, match="bulk reload could revert newer API changes"):
        _bulk(conn)


def test_rerun_changes_zero_rows(conn: psycopg.Connection) -> None:
    _bulk(conn)
    first = _api(conn)
    assert first.merged == 3
    build_gold(conn, load_cfpb())
    fact_before = _fact(conn)
    agg_before = conn.execute("SELECT * FROM gold.agg_complaint_month ORDER BY 1, 2, 3").fetchall()

    again = _api(conn)
    assert again.return_code == ReturnCode.SUCCESS
    assert again.landed == 3 and again.merged == 0
    _, code = build_gold(conn, load_cfpb())
    assert code == ReturnCode.NO_NEW_DATA
    assert _fact(conn) == fact_before
    agg_after = conn.execute("SELECT * FROM gold.agg_complaint_month ORDER BY 1, 2, 3").fetchall()
    assert agg_after == agg_before


def test_empty_window_is_no_new_data(conn: psycopg.Connection) -> None:
    result = _api(conn, CfpbReplay(records=[]))
    assert result.return_code == ReturnCode.NO_NEW_DATA
    status = conn.execute(
        "SELECT status, return_code FROM ctl.run WHERE run_id = %s", (result.run_id,)
    ).fetchone()
    assert status == ("skipped", 2)  # D6: code 2 is skipped for every writer


def test_bad_rows_are_quarantined_and_breach_returns_code_3(conn: psycopg.Connection) -> None:
    records = api_records()
    late = dict(records[1], complaint_id="108", date_received="2024-12-05T00:00:00-05:00")
    no_product = dict(records[2], complaint_id="109", product="")
    bad_id = dict(records[2], complaint_id="ABC")
    replay = CfpbReplay(records=[*records, late, no_product, bad_id], ignore_dates=True)
    result = _api(conn, replay)
    assert result.return_code == ReturnCode.QUALITY_THRESHOLD_BREACHED  # 3 of 6 > 1%
    assert result.quarantined == 3 and result.merged == 3  # good rows still reach silver
    rows = conn.execute(
        "SELECT complaint_id, rule_id, status FROM quarantine.complaint ORDER BY rule_id"
    ).fetchall()
    assert rows == [
        (108, "C02", "open"),
        (None, "complaint.complaint_id.not_null", "open"),
        (109, "complaint.product.not_null", "open"),
    ]
    payload = conn.execute(
        "SELECT payload ->> 'complaint_id' FROM quarantine.complaint WHERE complaint_id IS NULL"
    ).fetchone()
    assert payload == ("ABC",)  # the raw record is kept for reprocessing
    run = conn.execute(
        "SELECT status, return_code, rows_quarantined FROM ctl.run WHERE run_id = %s",
        (result.run_id,),
    ).fetchone()
    assert run == ("failed", 3, 3)  # D6: code 3 is failed, as for engine runs


def test_reprocess_refuses_an_api_quarantine_table(conn: psycopg.Connection, pg_dsn: str) -> None:
    """D5: a clear refusal (exit 64) instead of UndefinedColumn quarantine_id."""
    from typer.testing import CliRunner

    from de_core.cli import app
    from de_core.errors import EX_USAGE, CommandUsageError
    from de_core.validate import reprocess
    from tests.de_core.pipeline.helpers import CFPB_PIPELINE

    _api(conn)  # creates quarantine.complaint (empty) in the API layout
    dsn = pg_dsn  # conn.info.dsn drops the password, which CI's Postgres needs
    runs = conn.execute("SELECT count(*) FROM ctl.run").fetchone()
    with pytest.raises(CommandUsageError, match="engine pipeline entity"):
        reprocess(load_cfpb(), dsn=dsn, entity="complaint")
    out = CliRunner().invoke(
        app, ["reprocess", "-p", str(CFPB_PIPELINE), "-e", "complaint", "--target-dsn", dsn]
    )
    assert out.exit_code == EX_USAGE, out.output
    assert "API/file pipeline quarantine table" in out.output
    assert "Traceback" not in out.output and "quarantine_id does not exist" not in out.output
    assert conn.execute("SELECT count(*) FROM ctl.run").fetchone() == runs  # no run opened


def test_duplicate_keys_keep_the_newest(conn: psycopg.Connection) -> None:
    records = api_records()
    replay = CfpbReplay(records=[records[0], dict(records[0], company_response="Closed")])
    result = run_entity(
        conn,
        load_cfpb(),
        "complaint",
        mode="api",
        interval=INTERVAL,
        transport=replay.transport,
        sleep=lambda _: None,
    )
    # the HTTP source drops the repeated key (first wins within one read)
    assert result.extract is not None and result.extract.stats.duplicates_removed == 1
    assert result.merged == 1


def test_failure_marks_the_run_failed(conn: psycopg.Connection) -> None:
    import httpx

    def broken(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404, json={})

    with pytest.raises(Exception, match="404"):
        run_entity(
            conn,
            load_cfpb(),
            "complaint",
            mode="api",
            interval=INTERVAL,
            transport=httpx.MockTransport(broken),
            sleep=lambda _: None,
        )
    row = conn.execute(
        "SELECT status, return_code FROM ctl.run ORDER BY run_id DESC LIMIT 1"
    ).fetchone()
    assert row == ("failed", 4)
