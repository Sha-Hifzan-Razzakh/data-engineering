"""Counterparty matching run: standardise, block, score, decide, cluster, queue reviews.

``run_match`` takes the P5 run lock, then records one ``ctl.run`` (pipeline
``e1_p5_counterparty_match``) with a ``ctl.step_log`` row per step:

1. standardise names, 2. block, 3. score and band, 4. apply reviewer decisions,
5. cluster with stable counterparty ids (``silver.match_cluster``,
``silver.counterparty_xref``, ``ctl.counterparty_event``), 6. queue and expire reviews.

A second run while one holds the lock exits with return code 2. Over the pair budget the
run fails with return code 4 and nothing past the names is written.
"""

from __future__ import annotations

import hashlib
import json
import logging
from dataclasses import dataclass
from typing import Any

import psycopg

from de_core.errors import ReturnCode
from de_core.pipeline.api_pipeline import finish_run, log_step, start_run
from de_core.pipeline.sqlfiles import apply_sql_dir
from e1.p2.common import target_dsn
from e1.p5.blocking import PairBudgetExceeded, generate_pairs, write_pairs
from e1.p5.cluster import MappingRuleError, run_clustering
from e1.p5.common import pipeline_path, sql_path
from e1.p5.lock import pipeline_lock
from e1.p5.match_config import MatchConfig, load_match_config
from e1.p5.review import apply_decisions, queue_reviews
from e1.p5.scoring import PairScore, score_pairs, write_scores
from e1.p5.standardise import Standardiser, load_source_names, write_match_names

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class MatchRun:
    run_id: int
    return_code: ReturnCode
    names: int
    pairs: int
    decisions: dict[str, int]
    metrics: dict[str, Any]


def config_hash(cfg: MatchConfig) -> str:
    return hashlib.sha256(cfg.model_dump_json().encode()).hexdigest()


def ensure_tables(conn: psycopg.Connection) -> None:
    apply_sql_dir(conn, sql_path("ddl"))


def register_pipeline(conn: psycopg.Connection, cfg: MatchConfig, digest: str) -> None:
    """Upsert the ``ctl.pipeline`` row ``ctl.run`` refers to."""
    with conn.transaction():
        conn.execute(
            "INSERT INTO ctl.pipeline (pipeline_id, version, owner, description, config_hash) "
            "VALUES (%s, 1, %s, %s, %s) ON CONFLICT (pipeline_id) DO UPDATE SET "
            "owner = EXCLUDED.owner, description = EXCLUDED.description, "
            "config_hash = EXCLUDED.config_hash, enabled = true, applied_at = now()",
            (cfg.pipeline, cfg.owner, cfg.description, digest),
        )


def decision_counts(scores: list[PairScore]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for s in scores:
        counts[s.decision] = counts.get(s.decision, 0) + 1
    return dict(sorted(counts.items()))


def run_match(conn: psycopg.Connection, cfg: MatchConfig | None = None) -> MatchRun:
    """Run the matching steps on the current silver tables. ``conn`` must be autocommit."""
    cfg = cfg or load_match_config()
    ensure_tables(conn)
    digest = config_hash(cfg)
    register_pipeline(conn, cfg, digest)
    with pipeline_lock(conn, cfg.pipeline) as acquired:
        if not acquired:
            run_id = start_run(conn, cfg.pipeline, digest, {"steps": "locked"})
            message = "another run holds the pipeline lock"
            log.warning("%s: %s", cfg.pipeline, message)
            log_step(conn, run_id, 1, "lock", None, ReturnCode.NO_NEW_DATA, 0, message)
            finish_run(conn, run_id, ReturnCode.NO_NEW_DATA, params={"locked": True})
            return MatchRun(run_id, ReturnCode.NO_NEW_DATA, 0, 0, {}, {"locked": True})
        return _run_locked(conn, cfg, digest)


def _run_locked(conn: psycopg.Connection, cfg: MatchConfig, digest: str) -> MatchRun:
    run_id = start_run(conn, cfg.pipeline, digest, {"steps": "standardise..review"})
    std = Standardiser.from_config(cfg.standardise)

    records, per_source = load_source_names(conn, cfg, std)
    loaded = [name for name, n in per_source.items() if n >= 0]
    names = write_match_names(conn, records, run_id, loaded)
    log_step(conn, run_id, 1, "standardise", None, ReturnCode.SUCCESS, names, str(per_source))
    if not records:
        finish_run(conn, run_id, ReturnCode.NO_NEW_DATA, params={"per_source": per_source})
        return MatchRun(run_id, ReturnCode.NO_NEW_DATA, 0, 0, {}, {"per_source": per_source})

    try:
        pairs, metrics = generate_pairs(records, cfg.blocking)
    except PairBudgetExceeded as exc:
        details = exc.metrics.as_dict()
        log.error("%s", exc)
        log_step(conn, run_id, 2, "block", None, ReturnCode.FAILURE, exc.metrics.pairs, str(exc))
        finish_run(
            conn,
            run_id,
            ReturnCode.FAILURE,
            rows_read=names,
            params={"per_source": per_source, "blocking": details},
        )
        return MatchRun(run_id, ReturnCode.FAILURE, names, exc.metrics.pairs, {}, details)
    write_pairs(conn, pairs, run_id)
    log_step(conn, run_id, 2, "block", None, ReturnCode.SUCCESS, len(pairs), str(metrics.as_dict()))

    scores = score_pairs(pairs, records, cfg.scoring, cfg.thresholds)
    write_scores(conn, scores, run_id)
    decisions = decision_counts(scores)
    log_step(conn, run_id, 3, "score", None, ReturnCode.SUCCESS, len(scores), str(decisions))

    forced = apply_decisions(conn, run_id)
    log_step(conn, run_id, 4, "decide", None, ReturnCode.SUCCESS, forced, None)

    summary: dict[str, Any] = {
        "per_source": per_source,
        "blocking": metrics.as_dict(),
        "decisions": decisions,
        "forced_by_reviewer": forced,
    }
    try:
        clusters = run_clustering(conn, run_id, cfg.clustering.max_cluster_size)
    except MappingRuleError as exc:
        log.error("%s", exc)
        log_step(conn, run_id, 5, "cluster", None, ReturnCode.FAILURE, None, str(exc))
        finish_run(conn, run_id, ReturnCode.FAILURE, rows_read=names, params=summary)
        return MatchRun(run_id, ReturnCode.FAILURE, names, len(pairs), decisions, summary)
    summary["clusters"] = clusters.as_dict()
    log_step(
        conn,
        run_id,
        5,
        "cluster",
        None,
        ReturnCode.SUCCESS,
        clusters.records,
        json.dumps(clusters.as_dict(), default=str),
    )

    queue = queue_reviews(conn, run_id, clusters.flags, cfg.clustering.review_stale_days)
    summary["reviews"] = queue.as_dict()
    message = json.dumps(queue.as_dict())
    if queue.stale:
        message += f"; rule M05: {queue.stale} open reviews older than "
        message += f"{cfg.clustering.review_stale_days} days"
    log_step(conn, run_id, 6, "review", None, ReturnCode.SUCCESS, queue.open_total, message)

    finish_run(
        conn, run_id, ReturnCode.SUCCESS, rows_read=names, rows_written=len(scores), params=summary
    )
    return MatchRun(run_id, ReturnCode.SUCCESS, names, len(pairs), decisions, summary)


def match_counterparties(dsn: str | None = None, **_: Any) -> int:
    """Airflow callable: the P5 matching run. Returns a return code."""
    cfg = load_match_config(pipeline_path("match"))
    with psycopg.connect(target_dsn(dsn), autocommit=True) as conn:
        return int(run_match(conn, cfg).return_code)
