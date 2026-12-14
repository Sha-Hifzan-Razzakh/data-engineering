"""Matching steps 1-4 end to end on Postgres: names, pairs, scores and the run record."""

from __future__ import annotations

import json
from collections.abc import Iterator
from typing import Any

import psycopg
import pytest

pytest.importorskip("rapidfuzz")

from de_core.errors import ReturnCode
from de_core.state.migrate import upgrade
from e1.p5.match import run_match
from e1.p5.match_config import BlockingConfig
from tests.e1.p5.match_fixtures import WELLS_LEI, config

pytestmark = pytest.mark.db

SOURCES = """
CREATE SCHEMA IF NOT EXISTS silver;
CREATE TABLE silver.bank_institution (cert integer PRIMARY KEY, name text, city text,
    state_code char(2), website text, is_deleted boolean NOT NULL DEFAULT false);
CREATE TABLE silver.lei_entity (lei char(20) PRIMARY KEY, legal_name text, other_names text[],
    legal_country char(2), legal_region text, legal_city text,
    registration_authority_entity_id text);
CREATE TABLE silver.complaint (complaint_id bigint PRIMARY KEY, company_name text);
INSERT INTO silver.bank_institution VALUES
    (3511, 'Wells Fargo Bank, National Association', 'Sioux Falls', 'SD', 'www.wellsfargo.com',
     false),
    (628, 'JPMorgan Chase Bank, National Association', 'Columbus', 'OH', NULL, false),
    (1, 'Gone Bank', 'Nowhere', 'NY', NULL, true);
INSERT INTO silver.lei_entity VALUES
    ('KB1H1DSPRFMYMCUFXT09', 'WELLS FARGO BANK, NATIONAL ASSOCIATION',
     ARRAY['Wells Fargo Bank, N.A.'], 'US', 'US-SD', 'SIOUX FALLS', NULL),
    ('7H6GLXDRUGQFU57RNE97', 'JPMORGAN CHASE BANK, N.A.', NULL, 'US', 'US-OH', 'COLUMBUS', NULL),
    ('549300XXXXXXXXXXXX00', 'Some German Bank AG', NULL, 'DE', NULL, 'BERLIN', NULL);
INSERT INTO silver.complaint VALUES (1, 'WELLS FARGO & COMPANY'), (2, 'WELLS FARGO & COMPANY'),
    (3, 'JPMORGAN CHASE & CO.');
"""


@pytest.fixture
def conn(pg_dsn: str) -> Iterator[psycopg.Connection]:
    upgrade(pg_dsn)
    with psycopg.connect(pg_dsn, autocommit=True) as c:
        c.execute(SOURCES)
        yield c


def _rows(conn: psycopg.Connection, query: str, params: Any = None) -> list[dict[str, Any]]:
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        return cur.execute(query, params).fetchall()


def test_run_writes_names_pairs_and_scores(conn: psycopg.Connection) -> None:
    result = run_match(conn, config())
    assert result.return_code == ReturnCode.SUCCESS
    names = _rows(
        conn, "SELECT source, source_key, variant_no FROM silver.match_name ORDER BY 1, 2, 3"
    )
    keys = {(r["source"], r["source_key"]) for r in names}
    assert ("fdic", "1") not in keys  # soft-deleted bank skipped
    assert ("gleif", "549300XXXXXXXXXXXX00") not in keys  # outside US/AE
    assert ("cfpb", "WELLS FARGO & COMPANY") in keys  # distinct company names
    assert sum(1 for r in names if r["source"] == "cfpb") == 2
    # GLEIF other name dedupes to the same standardised name, so one variant only
    assert [r["variant_no"] for r in names if r["source_key"] == WELLS_LEI] == [0]

    scores = _rows(
        conn,
        "SELECT p.left_source, p.right_source, s.total_score, s.decision FROM silver.match_score s "
        "JOIN silver.match_candidate_pair p USING (run_id, pair_id) WHERE s.run_id = %s",
        (result.run_id,),
    )
    assert len(scores) == result.pairs == 6
    assert all(r["decision"] == "auto_match" for r in scores)

    run = _rows(
        conn, "SELECT status, return_code, params FROM ctl.run WHERE run_id = %s", (result.run_id,)
    )[0]
    assert (run["status"], run["return_code"]) == ("succeeded", 0)
    assert run["params"]["blocking"]["pairs"] == 6
    assert run["params"]["per_source"]["dld_developer"] == -1  # view missing on this database
    steps = _rows(
        conn,
        "SELECT step, message FROM ctl.step_log WHERE run_id = %s ORDER BY step_no",
        (result.run_id,),
    )
    # step messages are JSON (standardise: rows per source, -1 = source missing), not dict reprs
    assert json.loads(steps[0]["message"]) == run["params"]["per_source"]
    assert json.loads(steps[1]["message"])["pairs"] == 6
    assert json.loads(steps[2]["message"]) == {"auto_match": 6}
    assert [s["step"] for s in steps] == [
        "standardise",
        "block",
        "score",
        "decide",
        "cluster",
        "review",
        "golden",
        "metrics",
    ]


def test_rerun_gives_identical_scores(conn: psycopg.Connection) -> None:
    first = run_match(conn, config())
    second = run_match(conn, config())
    q = (
        "SELECT pair_id, deterministic_key, jaro_winkler_name, token_set_ratio, location_score, "
        "total_score, decision FROM silver.match_score WHERE run_id = %s ORDER BY pair_id"
    )
    assert _rows(conn, q, (first.run_id,)) == _rows(conn, q, (second.run_id,))
    assert first.run_id != second.run_id
    # match_name is refreshed, not duplicated
    assert _rows(conn, "SELECT count(*) AS n FROM silver.match_name")[0]["n"] == first.names


def test_budget_breach_fails_the_run_with_metrics(conn: psycopg.Connection) -> None:
    cfg = config().model_copy(update={"blocking": BlockingConfig(pair_budget=2)})
    result = run_match(conn, cfg)
    assert result.return_code == ReturnCode.FAILURE
    run = _rows(conn, "SELECT status, params FROM ctl.run WHERE run_id = %s", (result.run_id,))[0]
    assert run["status"] == "failed"
    assert run["params"]["blocking"]["budget"] == 2
    assert run["params"]["blocking"]["pairs"] == 3
    assert _rows(conn, "SELECT count(*) AS n FROM silver.match_score")[0]["n"] == 0
    msg = _rows(
        conn,
        "SELECT message FROM ctl.step_log WHERE run_id = %s AND step = 'block'",
        (result.run_id,),
    )
    assert "over the budget of 2" in json.dumps(msg)
