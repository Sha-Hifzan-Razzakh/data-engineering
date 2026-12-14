"""Survivorship, SCD Type 2 golden records, mergers and metrics end to end on Postgres."""

from __future__ import annotations

import datetime as dt
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import psycopg
import pytest

pytest.importorskip("rapidfuzz")
pytest.importorskip("networkx")

from de_core.errors import ReturnCode
from de_core.pipeline.sqlfiles import run_sql_file
from de_core.state.migrate import upgrade
from e1.p5 import scd2
from e1.p5.common import REPO, sql_path
from e1.p5.golden import BROKER, DEVELOPER, counterparty_spec
from e1.p5.match import run_match
from e1.p5.match_config import EvaluationConfig, MatchConfig, Thresholds
from tests.e1.p5.match_fixtures import WELLS_LEI, config, std

pytestmark = pytest.mark.db

ENBD_LEI = "549300ENBDXXXXXXXX01"
D1, D2, D3, D4 = (dt.date(2026, 1, d) for d in (5, 6, 7, 8))

SOURCES = f"""
CREATE SCHEMA IF NOT EXISTS silver;
CREATE TABLE silver.bank_institution (cert integer PRIMARY KEY, name text, address text,
    city text, state_code char(2), website text, is_active boolean,
    is_deleted boolean NOT NULL DEFAULT false);
CREATE TABLE silver.bank_history (event_id bigint PRIMARY KEY, cert integer,
    institution_name text, change_code text, change_description text, effective_date date,
    processed_date date, acquirer_cert integer, outgoing_cert integer, surviving_cert integer,
    is_merger boolean NOT NULL);
CREATE TABLE silver.lei_entity (lei char(20) PRIMARY KEY, legal_name text, other_names text[],
    legal_country char(2), legal_region text, legal_city text,
    registration_authority_entity_id text, entity_status text, successor_lei char(20));
CREATE TABLE silver.complaint (complaint_id bigint PRIMARY KEY, company_name text);
INSERT INTO silver.bank_institution VALUES
    (3511, 'Wells Fargo Bank, National Association', '101 N Phillips Ave', 'Sioux Falls',
     'SD', 'www.wellsfargo.com', true, false),
    (628, 'JPMorgan Chase Bank, National Association', '1111 Polaris Pkwy', 'Columbus', 'OH',
     NULL, true, false),
    (33869, 'Wachovia Bank, National Association', '301 S College St', 'Charlotte', 'NC',
     NULL, false, false);
INSERT INTO silver.lei_entity VALUES
    ('{WELLS_LEI}', 'WELLS FARGO BANK, NATIONAL ASSOCIATION',
     ARRAY['Wells Fargo Bank, N.A.'], 'US', 'US-SD', 'SIOUX FALLS', NULL, 'ACTIVE', NULL),
    ('7H6GLXDRUGQFU57RNE97', 'JPMORGAN CHASE BANK, N.A.', NULL, 'US', 'US-OH', 'COLUMBUS',
     NULL, 'ACTIVE', NULL),
    ('{ENBD_LEI}', 'Emirates NBD Bank (P.J.S.C)', NULL, 'AE', 'AE-DU', 'DUBAI', NULL,
     'ACTIVE', NULL);
INSERT INTO silver.complaint VALUES (1, 'WELLS FARGO & COMPANY'), (2, 'JPMORGAN CHASE & CO.'),
    (3, 'WACHOVIA BANK NA'), (4, 'WACHOVIA BANK NA');
"""

COMPLAINTS = """
INSERT INTO gold.fact_complaint (complaint_id, date_received_sk, product, issue, company_name,
    submitted_via, has_narrative, _source_run_id, _run_id)
VALUES (1, 20251201, 'Mortgage', 'Servicing', 'WELLS FARGO & COMPANY', 'Web', false, 1, 1),
       (2, 20251202, 'Checking', 'Fees', 'JPMORGAN CHASE & CO.', 'Web', false, 1, 1),
       (3, 20080601, 'Mortgage', 'Servicing', 'WACHOVIA BANK NA', 'Mail', false, 1, 1),
       (4, 20260107, 'Mortgage', 'Servicing', 'WACHOVIA BANK NA', 'Web', false, 1, 1);
"""

DLD = """
CREATE TABLE silver.dld_developer (developer_number bigint PRIMARY KEY, developer_name text,
    project_count integer, first_project_date date);
CREATE TABLE silver.dld_broker (broker_key text PRIMARY KEY, broker_number bigint,
    broker_name text, broker_name_ar text, office_name text, licence_start date,
    licence_end date, is_deleted boolean NOT NULL DEFAULT false);
INSERT INTO silver.dld_developer VALUES (101, 'EMAAR PROPERTIES PJSC', 40, '2002-01-01');
INSERT INTO silver.dld_broker VALUES
    ('B1', 1, 'Aisha Khan', NULL, 'EMAAR PROPERTIES', current_date - 400, current_date + 300,
     false);
"""


def no_eval() -> MatchConfig:
    """Matching config with the labelled-set regression off (it has its own tests)."""
    return config().model_copy(update={"evaluation": EvaluationConfig(labelled_pairs=None)})


@pytest.fixture
def conn(pg_dsn: str) -> Iterator[psycopg.Connection]:
    upgrade(pg_dsn)
    with psycopg.connect(pg_dsn, autocommit=True) as c:
        c.execute(SOURCES)
        for ddl in sorted((REPO / "sql/e1/p2/gold/ddl").glob("*fact_complaint*.sql")):
            c.execute(Path(ddl).read_text(encoding="utf-8").encode())
        c.execute(COMPLAINTS)
        yield c


def rows(conn: psycopg.Connection, query: str, params: Any = None) -> list[dict[str, Any]]:
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        return cur.execute(query, params).fetchall()


def cp_of(conn: psycopg.Connection, source: str, key: str) -> str:
    row = conn.execute(
        "SELECT counterparty_id FROM silver.counterparty_xref "
        "WHERE source = %s AND source_key = %s",
        (source, key),
    ).fetchone()
    assert row is not None, f"{source}:{key} not mapped"
    return str(row[0])


def versions(conn: psycopg.Connection, cp: str) -> list[dict[str, Any]]:
    return rows(
        conn,
        "SELECT version, legal_name, valid_from, valid_to, is_current, change_reason, "
        "successor_counterparty_id, entity_status, sources FROM gold.dim_counterparty "
        "WHERE counterparty_id = %s ORDER BY version",
        (cp,),
    )


def rules_hold(conn: psycopg.Connection) -> None:
    for spec in (counterparty_spec(std()), DEVELOPER, BROKER):
        assert scd2.check_m02(conn, spec) == [], spec.table
        assert scd2.check_m03(conn, spec) == [], spec.table
    dup = conn.execute(
        "SELECT counterparty_id FROM gold.dim_counterparty WHERE is_current "
        "GROUP BY counterparty_id HAVING count(*) > 1"
    ).fetchall()
    assert dup == []  # rule M02, checked directly as well


def test_first_run_builds_golden_records_with_audit(conn: psycopg.Connection) -> None:
    result = run_match(conn, no_eval(), run_date=D1)
    assert result.return_code == ReturnCode.SUCCESS
    wells = cp_of(conn, "fdic", "3511")
    assert cp_of(conn, "gleif", WELLS_LEI) == wells

    [v1] = versions(conn, wells)
    assert v1["version"] == 1 and v1["change_reason"] == "new" and v1["is_current"]
    assert v1["legal_name"] == "WELLS FARGO BANK, NATIONAL ASSOCIATION"  # GLEIF wins
    assert (v1["valid_from"], v1["valid_to"]) == (D1, dt.date(9999, 12, 31))
    assert v1["entity_status"] == "active"
    assert v1["sources"] == ["cfpb", "fdic", "gleif"]
    golden = rows(
        conn,
        "SELECT city, region, country, lei, fdic_cert, is_bank, aliases "
        "FROM gold.dim_counterparty WHERE counterparty_id = %s",
        (wells,),
    )[0]
    assert (golden["city"], golden["region"], golden["country"]) == ("SIOUX FALLS", "SD", "US")
    assert (golden["lei"], golden["fdic_cert"], golden["is_bank"]) == (WELLS_LEI, 3511, True)
    assert "WELLS FARGO & COMPANY" in golden["aliases"]

    # One audit row per attribute per counterparty on the first run.
    audit = rows(
        conn,
        "SELECT attribute, chosen_value, chosen_source, rule, candidates "
        "FROM ctl.survivorship_audit WHERE run_id = %s AND counterparty_id = %s "
        "ORDER BY attribute",
        (result.run_id, wells),
    )
    by_attr = {a["attribute"]: a for a in audit}
    assert set(by_attr) == {
        "legal_name",
        "country",
        "region",
        "city",
        "entity_status",
        "parent_lei",
    }
    assert by_attr["legal_name"]["chosen_source"] == "gleif"
    assert by_attr["legal_name"]["rule"] == "priority:gleif>fdic>dld_developer>dld_office>cfpb"
    assert {c["source"] for c in by_attr["legal_name"]["candidates"]} == {"gleif", "fdic", "cfpb"}
    assert by_attr["entity_status"]["chosen_source"] == "fdic"  # FDIC outranks GLEIF on status
    assert by_attr["entity_status"]["chosen_value"] == "active"
    counterparties = conn.execute(
        "SELECT count(DISTINCT counterparty_id) FROM silver.counterparty_xref"
    ).fetchone()
    audited = conn.execute(
        "SELECT count(*) FROM ctl.survivorship_audit WHERE run_id = %s", (result.run_id,)
    ).fetchone()
    assert counterparties and audited and audited[0] == counterparties[0] * 6

    # Complaints link to golden versions.
    linked = rows(
        conn,
        "SELECT f.complaint_id, d.counterparty_id FROM gold.fact_complaint f "
        "JOIN gold.dim_counterparty d USING (counterparty_sk) ORDER BY 1",
    )
    assert {r["complaint_id"]: r["counterparty_id"] for r in linked}[1] == wells
    assert all(r["counterparty_id"] != "CP00000000" for r in linked)
    rules_hold(conn)


def test_no_change_adds_no_version_and_no_audit(conn: psycopg.Connection) -> None:
    run_match(conn, no_eval(), run_date=D1)
    before = rows(conn, "SELECT * FROM gold.dim_counterparty ORDER BY counterparty_sk")
    second = run_match(conn, no_eval(), run_date=D2)
    assert second.return_code == ReturnCode.SUCCESS
    after = rows(conn, "SELECT * FROM gold.dim_counterparty ORDER BY counterparty_sk")
    strip = [{k: v for k, v in r.items() if k != "_updated_at"} for r in before]
    assert [{k: v for k, v in r.items() if k != "_updated_at"} for r in after] == strip
    audited = conn.execute(
        "SELECT count(*) FROM ctl.survivorship_audit WHERE run_id = %s", (second.run_id,)
    ).fetchone()
    assert audited == (0,)
    assert second.metrics["golden"]["dims"]["dim_counterparty"]["unchanged"] == len(
        {r["counterparty_id"] for r in before if r["counterparty_sk"] > 0}
    )
    rules_hold(conn)


def test_rename_creates_second_version_with_same_id(conn: psycopg.Connection) -> None:
    run_match(conn, no_eval(), run_date=D1)
    enbd = cp_of(conn, "gleif", ENBD_LEI)

    # Standardisation-only difference: not a change (tolerance rule).
    conn.execute(
        "UPDATE silver.lei_entity SET legal_name = 'EMIRATES NBD BANK P.J.S.C.' WHERE lei = %s",
        (ENBD_LEI,),
    )
    cosmetic = run_match(conn, no_eval(), run_date=D2)
    assert len(versions(conn, enbd)) == 1
    assert conn.execute(
        "SELECT count(*) FROM ctl.survivorship_audit WHERE run_id = %s AND counterparty_id = %s",
        (cosmetic.run_id, enbd),
    ).fetchone() == (0,)

    conn.execute(
        "UPDATE silver.lei_entity SET legal_name = 'Emirates NBD Bank Dubai Branch' WHERE lei = %s",
        (ENBD_LEI,),
    )
    renamed = run_match(conn, no_eval(), run_date=D3)
    assert renamed.return_code == ReturnCode.SUCCESS
    assert cp_of(conn, "gleif", ENBD_LEI) == enbd  # same counterparty_id
    v1, v2 = versions(conn, enbd)
    assert (v1["is_current"], v1["valid_to"]) == (False, D3)
    assert (v2["version"], v2["is_current"], v2["valid_from"]) == (2, True, D3)
    assert v2["change_reason"] == "name_change"
    assert v2["legal_name"] == "Emirates NBD Bank Dubai Branch"
    audit = rows(
        conn,
        "SELECT attribute, chosen_value FROM ctl.survivorship_audit "
        "WHERE run_id = %s AND counterparty_id = %s",
        (renamed.run_id, enbd),
    )
    assert audit == [{"attribute": "legal_name", "chosen_value": "Emirates NBD Bank Dubai Branch"}]

    # Same-day re-run with another change updates today's version instead of adding one.
    conn.execute(
        "UPDATE silver.lei_entity SET legal_name = 'Emirates NBD Bank Dubai Main Branch' "
        "WHERE lei = %s",
        (ENBD_LEI,),
    )
    run_match(conn, no_eval(), run_date=D3)
    assert [v["version"] for v in versions(conn, enbd)] == [1, 2]
    rules_hold(conn)


def test_fdic_merger_sets_successor_and_complaints_roll_up(conn: psycopg.Connection) -> None:
    run_match(conn, no_eval(), run_date=D1)
    wells = cp_of(conn, "fdic", "3511")
    wachovia = cp_of(conn, "fdic", "33869")
    assert cp_of(conn, "cfpb", "WACHOVIA BANK NA") == wachovia
    assert wachovia != wells

    conn.execute(
        "INSERT INTO silver.bank_history VALUES (1, 33869, 'Wachovia Bank, National Association', "
        "'223', 'Merger - Without Assistance', '2010-03-20', '2010-03-22', 3511, 33869, 3511, "
        "true)"
    )
    merged = run_match(conn, no_eval(), run_date=D4)
    assert merged.return_code == ReturnCode.SUCCESS
    assert merged.metrics["golden"]["successors"]["fdic_merger"] == 1

    v1, v2 = versions(conn, wachovia)
    assert (v1["is_current"], v1["valid_to"], v1["successor_counterparty_id"]) == (False, D4, None)
    assert (v2["is_current"], v2["change_reason"]) == (True, "merged_into")
    assert v2["successor_counterparty_id"] == wells
    assert v2["entity_status"] == "inactive"
    event = rows(
        conn,
        "SELECT event_type, counterparty_id, related_counterparty_id, cause "
        "FROM ctl.counterparty_event WHERE run_id = %s AND event_type = 'successor_set'",
        (merged.run_id,),
    )
    assert event == [
        {
            "event_type": "successor_set",
            "counterparty_id": wachovia,
            "related_counterparty_id": wells,
            "cause": "fdic_merger",
        }
    ]

    # Complaints still resolve to Wachovia's own versions and roll up to Wells Fargo.
    rolled = rows(
        conn,
        "SELECT complaint_id, counterparty_id, rollup_counterparty_id, successor_hops "
        "FROM gold.v_complaint_counterparty WHERE complaint_id IN (3, 4) ORDER BY 1",
    )
    assert [r["counterparty_id"] for r in rolled] == [wachovia, wachovia]
    assert [r["rollup_counterparty_id"] for r in rolled] == [wells, wells]
    assert [r["successor_hops"] for r in rolled] == [1, 1]
    sks = dict(
        conn.execute(
            "SELECT complaint_id, counterparty_sk FROM gold.fact_complaint "
            "WHERE complaint_id IN (3, 4)"
        ).fetchall()
    )
    by_version = {
        r[0]: r[1]
        for r in conn.execute(
            "SELECT version, counterparty_sk FROM gold.dim_counterparty WHERE counterparty_id = %s",
            (wachovia,),
        ).fetchall()
    }
    # 2008 complaint: before the first version -> version 1; 2026-01-07: valid then -> v1.
    assert sks == {3: by_version[1], 4: by_version[1]}

    # A rerun keeps the merger as it is: no further version, no second event.
    again = run_match(conn, no_eval(), run_date=dt.date(2026, 1, 9))
    assert len(versions(conn, wachovia)) == 2
    assert again.metrics["golden"]["successor_events"] == 0
    rules_hold(conn)


def test_match_merge_retires_into_survivor(conn: psycopg.Connection) -> None:
    # Run 1: only exact-name pairs auto-match, so CFPB's JPMorgan name stays on its own.
    strict = no_eval().model_copy(update={"thresholds": Thresholds(auto_match=0.9999, review=0.5)})
    run_match(conn, strict, run_date=D1)
    jpm = cp_of(conn, "fdic", "628")
    cfpb = cp_of(conn, "cfpb", "JPMORGAN CHASE & CO.")
    assert cfpb != jpm

    # Run 2 with the normal thresholds joins them: the smaller cluster's id is retired.
    merged = run_match(conn, no_eval(), run_date=D2)
    assert cp_of(conn, "cfpb", "JPMORGAN CHASE & CO.") == jpm
    # Wells Fargo's CFPB name joins its bank the same way, so two ids retire.
    assert merged.metrics["golden"]["successors"]["match_merge"] == 2
    v1, v2 = versions(conn, cfpb)
    assert (v1["is_current"], v1["valid_to"]) == (False, D2)
    assert (v2["change_reason"], v2["successor_counterparty_id"]) == ("merged_into", jpm)
    assert v2["sources"] == [] and v2["is_current"]
    # The complaint now points at the survivor's version.
    linked = conn.execute(
        "SELECT d.counterparty_id FROM gold.fact_complaint f "
        "JOIN gold.dim_counterparty d USING (counterparty_sk) WHERE f.complaint_id = 2"
    ).fetchone()
    assert linked == (jpm,)

    # Later runs keep the retired id's merged_into version open (no source_removed close).
    run_match(conn, no_eval(), run_date=D3)
    assert [v["version"] for v in versions(conn, cfpb)] == [1, 2]
    assert versions(conn, cfpb)[1]["is_current"]
    rules_hold(conn)


def test_quality_rules_detect_broken_history(conn: psycopg.Connection) -> None:
    run_match(conn, no_eval(), run_date=D1)
    conn.execute(
        "UPDATE silver.lei_entity SET legal_name = 'Emirates NBD Bank Dubai Branch' WHERE lei = %s",
        (ENBD_LEI,),
    )
    run_match(conn, no_eval(), run_date=D3)
    enbd = cp_of(conn, "gleif", ENBD_LEI)
    spec = counterparty_spec(std())
    conn.execute(
        "UPDATE gold.dim_counterparty SET valid_to = %s WHERE counterparty_id = %s AND version = 1",
        (D2, enbd),
    )
    assert scd2.check_m03(conn, spec) == [enbd]  # gap between D2 and D3
    conn.execute("DROP INDEX gold.dim_counterparty_one_current")
    conn.execute(
        "UPDATE gold.dim_counterparty SET valid_to = '9999-12-31', is_current = true "
        "WHERE counterparty_id = %s AND version = 1",
        (enbd,),
    )
    assert scd2.check_m02(conn, spec) == [enbd]


def test_dld_developer_and_broker_dimensions(conn: psycopg.Connection) -> None:
    conn.execute(DLD)
    run_sql_file(conn, sql_path("views/dld_parties.sql"))
    run_match(conn, no_eval(), run_date=D1)
    dev = rows(conn, "SELECT * FROM gold.dim_developer WHERE developer_id = 101")
    assert len(dev) == 1 and dev[0]["change_reason"] == "new"
    assert dev[0]["counterparty_id"] == cp_of(conn, "dld_developer", "101")
    assert dev[0]["licence_status"] == "unknown"
    broker = rows(conn, "SELECT * FROM gold.dim_broker WHERE broker_key = 'B1'")
    assert len(broker) == 1 and broker[0]["licence_status"] == "active"
    assert broker[0]["office_counterparty_id"] == cp_of(conn, "dld_office", "EMAAR PROPERTIES")

    # Licence lapses: a tracked change -> new version. A phone-like in-place field doesn't.
    conn.execute("UPDATE silver.dld_broker SET licence_end = current_date - 1")
    run_match(conn, no_eval(), run_date=D2)
    versions_b = rows(
        conn,
        "SELECT version, licence_status, change_reason, is_current FROM gold.dim_broker "
        "WHERE broker_key = 'B1' ORDER BY version",
    )
    assert [(v["version"], v["licence_status"], v["is_current"]) for v in versions_b] == [
        (1, "active", False),
        (2, "expired", True),
    ]
    assert versions_b[1]["change_reason"] == "status_change"
    conn.execute("UPDATE silver.dld_broker SET broker_name_ar = 'عائشة خان'")
    run_match(conn, no_eval(), run_date=D3)
    in_place = rows(
        conn, "SELECT version, name_ar FROM gold.dim_broker WHERE broker_key = 'B1' AND is_current"
    )
    assert in_place == [{"version": 2, "name_ar": "عائشة خان"}]

    # A broker that leaves the source is closed with no new version.
    conn.execute("UPDATE silver.dld_broker SET is_deleted = true")
    run_match(conn, no_eval(), run_date=D4)
    assert rows(
        conn, "SELECT count(*) AS n FROM gold.dim_broker WHERE broker_key = 'B1' AND is_current"
    ) == [{"n": 0}]
    rules_hold(conn)


def test_metrics_and_m06(conn: psycopg.Connection) -> None:
    first = run_match(conn, config(), run_date=D1)
    assert first.return_code == ReturnCode.SUCCESS
    metrics = {
        r["metric"]: r
        for r in rows(conn, "SELECT * FROM ctl.match_metrics WHERE run_id = %s", (first.run_id,))
    }
    for name in (
        "candidate_pairs",
        "match_rate:fdic",
        "auto_match_share",
        "review_open",
        "review_oldest_days",
        "cluster_size_p50",
        "cluster_size_max",
        "ids_changed",
        "precision",
        "recall",
    ):
        assert name in metrics, name
    assert float(metrics["precision"]["value"]) >= 0.95 and not metrics["precision"]["breached"]
    assert float(metrics["recall"]["value"]) >= 0.85
    assert all(m["previous_value"] is None for m in metrics.values())

    second = run_match(conn, config(), run_date=D2)
    prev = rows(
        conn,
        "SELECT metric, value, previous_value FROM ctl.match_metrics WHERE run_id = %s "
        "AND metric = 'candidate_pairs'",
        (second.run_id,),
    )[0]
    assert prev["previous_value"] == prev["value"]  # drift vs last run

    strict = config().model_copy(update={"evaluation": EvaluationConfig(min_precision=0.999)})
    failed = run_match(conn, strict, run_date=D3)
    assert failed.return_code == ReturnCode.QUALITY_THRESHOLD_BREACHED  # rule M06
    breached = conn.execute(
        "SELECT breached FROM ctl.match_metrics WHERE run_id = %s AND metric = 'precision'",
        (failed.run_id,),
    ).fetchone()
    assert breached == (True,)
    step = rows(
        conn,
        "SELECT return_code, message FROM ctl.step_log WHERE run_id = %s AND step = 'metrics'",
        (failed.run_id,),
    )[0]
    assert step["return_code"] == 3 and "M06" in step["message"]
