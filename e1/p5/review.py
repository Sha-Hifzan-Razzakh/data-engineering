"""Reviewer workflow for counterparty matching (ADR-034, rules M05).

- Pairs scoring in the review band (0.80 to 0.92) and pairs the cluster guard refused to
  merge are queued in ``ctl.match_review``, one open row per pair (``pair_key`` = pair_id).
- A reviewer accepts (``match``) or rejects (``no_match``) a review with a reason. The
  decision goes to ``ctl.match_decision`` and forces that pair's result on every later run.
- A new decision on the same pair closes the old one; ``undo`` closes it without a
  replacement. Closing an accepted match is the unmerge path: the next run splits the
  cluster and records an ``unmerged`` event.
- An open review whose pair no longer qualifies is marked ``expired``. Open reviews older
  than ``review_stale_days`` raise a warning (M05).
"""

from __future__ import annotations

import json
import logging
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Literal

import psycopg
from psycopg.rows import dict_row

from e1.p5.cluster import GuardFlag

log = logging.getLogger(__name__)

Decision = Literal["match", "no_match"]


class ReviewError(ValueError):
    """A reviewer command was refused (unknown review, missing reason, nothing to undo)."""


@dataclass(frozen=True)
class QueueSummary:
    queued: int
    refreshed: int
    expired: int
    open_total: int
    stale: int

    def as_dict(self) -> dict[str, int]:
        return {
            "queued": self.queued,
            "refreshed": self.refreshed,
            "expired": self.expired,
            "open_total": self.open_total,
            "stale": self.stale,
        }


def apply_decisions(conn: psycopg.Connection, run_id: int) -> int:
    """Force this run's scores for pairs with a reviewer decision in force."""
    with conn.transaction():
        cur = conn.execute(
            "UPDATE silver.match_score s SET decision = CASE d.decision "
            "WHEN 'match' THEN 'forced_match' ELSE 'forced_no_match' END, "
            "decision_source = 'reviewer', review_id = d.review_id "
            "FROM ctl.match_decision d "
            "WHERE d.valid_to IS NULL AND d.pair_key = s.pair_id AND s.run_id = %s",
            (run_id,),
        )
    return cur.rowcount


_BAND_SQL = """
INSERT INTO _queue (pair_key, queue_reason, left_source, left_key, right_source, right_key,
                    total_score, feature_scores)
SELECT s.pair_id, 'score_band', p.left_source, p.left_key, p.right_source, p.right_key,
       s.total_score,
       jsonb_build_object('jaro_winkler_name', s.jaro_winkler_name,
                          'token_set_ratio', s.token_set_ratio,
                          'location_score', s.location_score,
                          'location_known', s.location_known)
FROM silver.match_score s JOIN silver.match_candidate_pair p USING (run_id, pair_id)
WHERE s.run_id = %s AND s.decision = 'review'
ON CONFLICT (pair_key) DO NOTHING
"""


def queue_reviews(
    conn: psycopg.Connection,
    run_id: int,
    flags: Sequence[GuardFlag] = (),
    stale_days: int = 14,
) -> QueueSummary:
    """Queue band pairs and guard-refused pairs; expire reviews that no longer qualify."""
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            "CREATE TEMP TABLE _queue (pair_key char(64) PRIMARY KEY, queue_reason text, "
            "left_source text, left_key text, right_source text, right_key text, "
            "total_score numeric(5,4), feature_scores jsonb) ON COMMIT DROP"
        )
        # Guard reasons win over the band: they explain why a match was held back.
        for flag in flags:
            for e in flag.queued:
                ls, lk = e.left.split(":", 1)
                rs, rk = e.right.split(":", 1)
                cur.execute(
                    "INSERT INTO _queue VALUES (%s, %s, %s, %s, %s, %s, %s, %s) "
                    "ON CONFLICT (pair_key) DO NOTHING",
                    (
                        e.pair_id,
                        flag.reason,
                        ls,
                        lk,
                        rs,
                        rk,
                        e.score,
                        json.dumps({"method": e.method}),
                    ),
                )
        cur.execute(_BAND_SQL, (run_id,))
        # A pair already decided needs no review.
        cur.execute(
            "DELETE FROM _queue q USING ctl.match_decision d "
            "WHERE d.valid_to IS NULL AND d.pair_key = q.pair_key"
        )
        refreshed = cur.execute(
            "UPDATE ctl.match_review r SET last_seen_run_id = %s, queue_reason = q.queue_reason, "
            "total_score = q.total_score, feature_scores = q.feature_scores "
            "FROM _queue q WHERE r.pair_key = q.pair_key AND r.status = 'open'",
            (run_id,),
        ).rowcount
        queued = cur.execute(
            "INSERT INTO ctl.match_review (pair_key, created_run_id, last_seen_run_id, "
            "queue_reason, left_source, left_key, left_name, right_source, right_key, "
            "right_name, total_score, feature_scores) "
            "SELECT q.pair_key, %(run)s, %(run)s, q.queue_reason, q.left_source, q.left_key, "
            "COALESCE(ln.name_raw, q.left_key), q.right_source, q.right_key, "
            "COALESCE(rn.name_raw, q.right_key), q.total_score, q.feature_scores "
            "FROM _queue q "
            "LEFT JOIN silver.match_name ln ON ln.source = q.left_source "
            "  AND ln.source_key = q.left_key AND ln.variant_no = 0 "
            "LEFT JOIN silver.match_name rn ON rn.source = q.right_source "
            "  AND rn.source_key = q.right_key AND rn.variant_no = 0 "
            "WHERE NOT EXISTS (SELECT 1 FROM ctl.match_review r "
            "  WHERE r.pair_key = q.pair_key AND r.status = 'open')",
            {"run": run_id},
        ).rowcount
        expired = cur.execute(
            "UPDATE ctl.match_review r SET status = 'expired' WHERE r.status = 'open' "
            "AND NOT EXISTS (SELECT 1 FROM _queue q WHERE q.pair_key = r.pair_key)"
        ).rowcount
        row = cur.execute(
            "SELECT count(*), count(*) FILTER (WHERE created_at < now() - make_interval("
            "days => %s)) FROM ctl.match_review WHERE status = 'open'",
            (stale_days,),
        ).fetchone()
    assert row is not None
    open_total, stale = int(row[0]), int(row[1])
    if stale:
        log.warning(
            "rule M05: %d open reviews are older than %d days; decide or expire them",
            stale,
            stale_days,
        )
    return QueueSummary(queued, refreshed, expired, open_total, stale)


def _need_reason(reason: str | None) -> str:
    if reason is None or not reason.strip():
        raise ReviewError("a reason is required")
    return reason.strip()


def decide(
    conn: psycopg.Connection, review_id: int, decision: Decision, by: str, reason: str | None
) -> None:
    """Record a reviewer decision; it replaces any decision in force for the pair."""
    if decision not in ("match", "no_match"):
        raise ReviewError(f"decision must be match or no_match, not {decision!r}")
    why = _need_reason(reason)
    if not by.strip():
        raise ReviewError("the reviewer name is required")
    with conn.transaction():
        row = conn.execute(
            "SELECT pair_key FROM ctl.match_review WHERE review_id = %s FOR UPDATE", (review_id,)
        ).fetchone()
        if row is None:
            raise ReviewError(f"review {review_id} does not exist")
        pair_key = row[0]
        conn.execute(
            "UPDATE ctl.match_decision SET valid_to = clock_timestamp(), closed_by = %s, "
            "close_reason = %s WHERE pair_key = %s AND valid_to IS NULL",
            (by, f"superseded by review {review_id}: {why}", pair_key),
        )
        conn.execute(
            "INSERT INTO ctl.match_decision (pair_key, decision, review_id) VALUES (%s, %s, %s)",
            (pair_key, decision, review_id),
        )
        # Any other open review of the same pair is answered by this one.
        conn.execute(
            "UPDATE ctl.match_review SET status = 'expired' "
            "WHERE pair_key = %s AND status = 'open' AND review_id <> %s",
            (pair_key, review_id),
        )
        conn.execute(
            "UPDATE ctl.match_review SET status = 'decided', decision = %s, decided_by = %s, "
            "decided_at = now(), reason = %s WHERE review_id = %s",
            (decision, by, why, review_id),
        )
    log.info("review %s decided %s by %s", review_id, decision, by)


def undo(conn: psycopg.Connection, review_id: int, by: str, reason: str | None) -> None:
    """Close the decision this review put in force; the pair goes back to its score."""
    why = _need_reason(reason)
    with conn.transaction():
        row = conn.execute(
            "SELECT pair_key FROM ctl.match_review WHERE review_id = %s FOR UPDATE", (review_id,)
        ).fetchone()
        if row is None:
            raise ReviewError(f"review {review_id} does not exist")
        closed = conn.execute(
            "UPDATE ctl.match_decision SET valid_to = clock_timestamp(), closed_by = %s, "
            "close_reason = %s WHERE review_id = %s AND valid_to IS NULL",
            (by, f"undo: {why}", review_id),
        ).rowcount
        if not closed:
            raise ReviewError(f"review {review_id} has no decision in force to undo")
        other_open = conn.execute(
            "SELECT 1 FROM ctl.match_review WHERE pair_key = %s AND status = 'open'", (row[0],)
        ).fetchone()
        conn.execute(
            "UPDATE ctl.match_review SET status = %s, decision = NULL, decided_by = NULL, "
            "decided_at = NULL, reason = NULL WHERE review_id = %s",
            ("expired" if other_open else "open", review_id),
        )
    log.info("review %s undone by %s", review_id, by)


def list_reviews(
    conn: psycopg.Connection, status: str = "open", limit: int = 50
) -> list[dict[str, Any]]:
    """Reviews with a given status, highest score first."""
    with conn.cursor(row_factory=dict_row) as cur:
        return cur.execute(
            "SELECT review_id, queue_reason, left_source, left_key, left_name, right_source, "
            "right_key, right_name, total_score, status, decision, decided_by, created_at "
            "FROM ctl.match_review WHERE status = %s "
            "ORDER BY total_score DESC NULLS LAST, review_id LIMIT %s",
            (status, limit),
        ).fetchall()
