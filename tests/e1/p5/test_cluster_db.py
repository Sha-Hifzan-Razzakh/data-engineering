"""Clustering, stable ids, review decisions and the run lock end to end on Postgres."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import psycopg
import pytest

pytest.importorskip("rapidfuzz")
pytest.importorskip("networkx")

from de_core.errors import ReturnCode
from de_core.state.migrate import upgrade
from e1.p5.lock import pipeline_lock
from e1.p5.match import run_match
from e1.p5.match_config import ClusteringConfig, MatchConfig, Thresholds
from e1.p5.review import ReviewError, decide, list_reviews, undo
from tests.e1.p5.match_fixtures import WELLS_LEI, config
from tests.e1.p5.test_match_db import SOURCES

pytestmark = pytest.mark.db

WELLS_FDIC = "fdic:3511"
WELLS_GLEIF = f"gleif:{WELLS_LEI}"
WELLS_CFPB = "cfpb:WELLS FARGO & COMPANY"


@pytest.fixture
def conn(pg_dsn: str) -> Iterator[psycopg.Connection]:
    upgrade(pg_dsn)
    with psycopg.connect(pg_dsn, autocommit=True) as c:
        c.execute(SOURCES)
        yield c


def review_everything() -> MatchConfig:
    """Thresholds that send every fuzzy pair to review, so reviewers decide the clusters."""
    return config().model_copy(update={"thresholds": Thresholds(auto_match=0.9999, review=0.5)})


def xref(conn: psycopg.Connection) -> dict[str, str]:
    rows = conn.execute(
        "SELECT source || ':' || source_key, counterparty_id FROM silver.counterparty_xref"
    ).fetchall()
    return dict(rows)


def events(conn: psycopg.Connection, run_id: int) -> list[dict[str, Any]]:
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        return cur.execute(
            "SELECT event_type, counterparty_id, related_counterparty_id, source_keys_moved, "
            "cause, review_id FROM ctl.counterparty_event WHERE run_id = %s ORDER BY event_id",
            (run_id,),
        ).fetchall()


def review_id_for(conn: psycopg.Connection, a: str, b: str) -> int:
    left, right = sorted((a, b))
    ls, lk = left.split(":", 1)
    rs, rk = right.split(":", 1)
    row = conn.execute(
        "SELECT review_id FROM ctl.match_review WHERE left_source = %s AND left_key = %s "
        "AND right_source = %s AND right_key = %s ORDER BY review_id DESC LIMIT 1",
        (ls, lk, rs, rk),
    ).fetchone()
    assert row is not None, f"no review for {a} / {b}"
    return int(row[0])


def test_every_record_maps_once_and_reruns_keep_ids(conn: psycopg.Connection) -> None:
    first = run_match(conn, config())
    assert first.return_code == ReturnCode.SUCCESS
    names = conn.execute(
        "SELECT count(DISTINCT (source, source_key)) FROM silver.match_name"
    ).fetchone()
    mapping = xref(conn)
    assert names is not None and len(mapping) == names[0]  # rule M01
    # The three Wells Fargo records are one counterparty, JPMorgan's three another.
    assert mapping[WELLS_FDIC] == mapping[WELLS_GLEIF] == mapping[WELLS_CFPB]
    assert len(set(mapping.values())) == 2
    assert all(v.startswith("CP") and len(v) == 10 for v in mapping.values())
    assert {e["event_type"] for e in events(conn, first.run_id)} == {"created"}

    second = run_match(conn, config())
    assert xref(conn) == mapping
    assert events(conn, second.run_id) == []
    kinds = conn.execute(
        "SELECT DISTINCT id_assignment FROM silver.match_cluster WHERE run_id = %s",
        (second.run_id,),
    ).fetchall()
    assert kinds == [("carried",)]
    method = conn.execute("SELECT DISTINCT match_method FROM silver.counterparty_xref").fetchall()
    assert method == [("fuzzy_auto",)]


def test_band_pairs_are_queued_and_decisions_force_the_result(conn: psycopg.Connection) -> None:
    cfg = review_everything()
    first = run_match(conn, cfg)
    before = xref(conn)
    # Identical FDIC and GLEIF legal names score 1.0 and still auto-match; the CFPB trade
    # names fall in the band and wait for a reviewer.
    assert before[WELLS_FDIC] == before[WELLS_GLEIF] != before[WELLS_CFPB]
    assert len(set(before.values())) == 4
    open_reviews = list_reviews(conn)
    assert len(open_reviews) == 4
    assert {r["queue_reason"] for r in open_reviews} == {"score_band"}
    assert all(r["left_source"] == "cfpb" for r in open_reviews)

    # Accept the CFPB name: next run merges it into the larger FDIC/GLEIF counterparty.
    cfpb_fdic = review_id_for(conn, WELLS_FDIC, WELLS_CFPB)
    decide(conn, cfpb_fdic, "match", "tester", "same group")
    merged = run_match(conn, cfg)
    after = xref(conn)
    survivor = before[WELLS_FDIC]
    assert after[WELLS_FDIC] == after[WELLS_GLEIF] == after[WELLS_CFPB] == survivor
    (event,) = events(conn, merged.run_id)
    assert (event["event_type"], event["counterparty_id"], event["related_counterparty_id"]) == (
        "merged",
        survivor,
        before[WELLS_CFPB],
    )
    assert event["cause"] == "reviewer"
    forced = conn.execute(
        "SELECT decision, decision_source, review_id FROM silver.match_score s "
        "JOIN silver.match_candidate_pair p USING (run_id, pair_id) WHERE s.run_id = %s "
        "AND p.left_key = 'WELLS FARGO & COMPANY' AND p.right_source = 'fdic'",
        (merged.run_id,),
    ).fetchone()
    assert forced == ("forced_match", "reviewer", cfpb_fdic)
    method = conn.execute(
        "SELECT match_method FROM silver.counterparty_xref WHERE source = 'cfpb' "
        "AND source_key = 'WELLS FARGO & COMPANY'"
    ).fetchone()
    assert method == ("reviewer",)
    assert [r["review_id"] for r in list_reviews(conn, "decided")] == [cfpb_fdic]
    # The other Wells CFPB pair is answered by the cluster; it still waits for a reviewer.
    assert len(list_reviews(conn)) == 3

    # Reverse it: the CFPB record splits off and the larger part keeps the id.
    decide(conn, cfpb_fdic, "no_match", "tester", "holding company, not the bank")
    decide(
        conn,
        review_id_for(conn, WELLS_CFPB, WELLS_GLEIF),
        "no_match",
        "tester",
        "holding company, not the bank",
    )
    split = run_match(conn, cfg)
    final = xref(conn)
    assert final[WELLS_FDIC] == final[WELLS_GLEIF] == survivor
    assert final[WELLS_CFPB] not in (survivor, before[WELLS_CFPB])  # retired ids never return
    (event,) = events(conn, split.run_id)
    assert event["event_type"] == "unmerged"
    assert event["cause"] == "reviewer"
    assert event["related_counterparty_id"] == survivor
    assert event["counterparty_id"] == final[WELLS_CFPB]
    assert event["source_keys_moved"] == [WELLS_CFPB]
    assert event["review_id"] is not None
    history = conn.execute(
        "SELECT count(*) FILTER (WHERE valid_to IS NOT NULL), count(*) "
        "FROM ctl.match_decision WHERE review_id = %s",
        (cfpb_fdic,),
    ).fetchone()
    assert history == (1, 2)  # the accepted match was closed; the rejection is in force
    assert first.run_id < merged.run_id < split.run_id


def test_undo_withdraws_a_decision_and_reopens_the_review(conn: psycopg.Connection) -> None:
    cfg = review_everything()
    run_match(conn, cfg)
    rid = review_id_for(conn, WELLS_FDIC, WELLS_CFPB)
    decide(conn, rid, "match", "tester", "same group")
    run_match(conn, cfg)
    assert xref(conn)[WELLS_FDIC] == xref(conn)[WELLS_CFPB]

    undo(conn, rid, "tester", "decided too fast")
    status = conn.execute(
        "SELECT status, decision FROM ctl.match_review WHERE review_id = %s", (rid,)
    ).fetchone()
    assert status == ("open", None)
    run_match(conn, cfg)
    assert xref(conn)[WELLS_FDIC] != xref(conn)[WELLS_CFPB]
    with pytest.raises(ReviewError, match="no decision in force"):
        undo(conn, rid, "tester", "again")


def test_decisions_need_a_reason_and_a_known_review(conn: psycopg.Connection) -> None:
    run_match(conn, review_everything())
    rid = review_id_for(conn, WELLS_FDIC, WELLS_CFPB)
    with pytest.raises(ReviewError, match="reason"):
        decide(conn, rid, "match", "tester", "  ")
    with pytest.raises(ReviewError, match="does not exist"):
        decide(conn, 999_999, "match", "tester", "x")


def test_reviews_expire_when_the_pair_leaves_the_band(conn: psycopg.Connection) -> None:
    run_match(conn, review_everything())
    assert len(list_reviews(conn)) == 4
    run_match(conn, config())  # default thresholds: every pair auto-matches now
    assert list_reviews(conn) == []
    assert len(list_reviews(conn, "expired")) == 4


def test_giant_cluster_is_held_back_for_review(conn: psycopg.Connection) -> None:
    cfg = config().model_copy(update={"clustering": ClusteringConfig(max_cluster_size=2)})
    result = run_match(conn, cfg)
    assert result.return_code == ReturnCode.SUCCESS
    assert len(set(xref(conn).values())) == 6  # both 3-record clusters held back
    queued = list_reviews(conn, limit=100)
    assert len(queued) == 6
    assert {r["queue_reason"] for r in queued} == {"giant_cluster"}
    guarded = conn.execute(
        "SELECT count(*) FROM silver.match_cluster WHERE run_id = %s "
        "AND guard_reason = 'giant_cluster'",
        (result.run_id,),
    ).fetchone()
    assert guarded == (6,)
    assert result.metrics["clusters"]["guard"][0]["reason"] == "giant_cluster"


def test_stale_reviews_warn(conn: psycopg.Connection) -> None:
    cfg = review_everything()
    run_match(conn, cfg)
    conn.execute("UPDATE ctl.match_review SET created_at = now() - interval '20 days'")
    result = run_match(conn, cfg)
    assert result.metrics["reviews"]["stale"] == 4
    message = conn.execute(
        "SELECT message FROM ctl.step_log WHERE run_id = %s AND step = 'review'",
        (result.run_id,),
    ).fetchone()
    assert message is not None and "rule M05" in message[0]


def test_second_run_exits_while_the_lock_is_held(conn: psycopg.Connection, pg_dsn: str) -> None:
    cfg = config()
    run_match(conn, cfg)  # tables and the pipeline row exist
    before = xref(conn)
    with (
        psycopg.connect(pg_dsn, autocommit=True) as other,
        pipeline_lock(other, cfg.pipeline) as held,
    ):
        assert held
        result = run_match(conn, cfg)
    assert result.return_code == ReturnCode.NO_NEW_DATA
    assert result.metrics == {"locked": True}
    assert xref(conn) == before
    status = conn.execute(
        "SELECT status, return_code FROM ctl.run WHERE run_id = %s", (result.run_id,)
    ).fetchone()
    assert status == ("skipped", 2)  # D6: code 2 is skipped for every writer
    # The lock is free again afterwards.
    assert run_match(conn, cfg).return_code == ReturnCode.SUCCESS
