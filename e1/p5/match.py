"""Counterparty matching run, steps 1-4: standardise, block, score, band.

``run_match`` records one ``ctl.run`` (pipeline ``e1_p5_counterparty_match``) with a
``ctl.step_log`` row per step and the blocking metrics in the run params. Over the pair
budget the run fails with return code 4 and nothing past the names is written.
"""

from __future__ import annotations

import hashlib
import logging
from dataclasses import dataclass
from typing import Any

import psycopg

from de_core.errors import ReturnCode
from de_core.pipeline.api_pipeline import finish_run, log_step, start_run
from de_core.pipeline.sqlfiles import apply_sql_dir
from e1.p2.common import target_dsn
from e1.p5.blocking import PairBudgetExceeded, generate_pairs, write_pairs
from e1.p5.common import pipeline_path, sql_path
from e1.p5.match_config import MatchConfig, load_match_config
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
    """Run steps 1-4 on the current silver tables. ``conn`` must be autocommit."""
    cfg = cfg or load_match_config()
    ensure_tables(conn)
    digest = config_hash(cfg)
    register_pipeline(conn, cfg, digest)
    run_id = start_run(conn, cfg.pipeline, digest, {"steps": "standardise..score"})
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

    summary: dict[str, Any] = {
        "per_source": per_source,
        "blocking": metrics.as_dict(),
        "decisions": decisions,
    }
    finish_run(
        conn, run_id, ReturnCode.SUCCESS, rows_read=names, rows_written=len(scores), params=summary
    )
    return MatchRun(run_id, ReturnCode.SUCCESS, names, len(pairs), decisions, summary)


def match_counterparties(dsn: str | None = None, **_: Any) -> int:
    """Airflow callable: steps 1-4 of P5. Returns a return code."""
    cfg = load_match_config(pipeline_path("match"))
    with psycopg.connect(target_dsn(dsn), autocommit=True) as conn:
        return int(run_match(conn, cfg).return_code)
