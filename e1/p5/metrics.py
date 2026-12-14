"""Step 8 of counterparty matching: run metrics and the labelled-pair regression.

``ctl.match_metrics`` gets one row per metric per run, with the previous run's value next to
it (drift) and ``breached`` when the value is outside its band:

=====================  ==================================================  =================
metric                 meaning                                             band
=====================  ==================================================  =================
candidate_pairs        pairs scored this run                               -
match_rate:<source>    share of the source's records in a multi-record     drift <= 0.10
                       counterparty
auto_match_share       auto matches / (auto matches + review band)         -
review_open            open reviews                                        -
review_oldest_days     age of the oldest open review                       <= stale days
cluster_size_p50/max   records per counterparty                            max <= guard size
ids_changed            records whose counterparty_id changed this run      -
precision / recall     labelled-pair regression                            >= 0.95 / 0.85
=====================  ==================================================  =================

Rule M06: precision below ``evaluation.min_precision`` fails the run (return code 3).
Recall below its band is recorded as breached and logged; it doesn't fail the run.

The labelled set (``tests/e1/p5/fixtures/labelled_pairs.csv``) is synthetic: pairs built by
hand over the fixture names, labelled by construction (known variants of one name are
matches; different institutions that block together are not). It is a regression check of
the scoring config, not a measurement of production precision.
"""

from __future__ import annotations

import csv
import logging
import statistics
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import psycopg

from e1.p5.blocking import CandidatePair, pair_id
from e1.p5.common import REPO
from e1.p5.match_config import EvaluationConfig, MatchConfig
from e1.p5.scoring import score_pairs
from e1.p5.standardise import NameRecord, Standardiser, build_records

log = logging.getLogger(__name__)

LABELS = {"match", "no_match"}


@dataclass(frozen=True)
class LabelledPair:
    pair_no: int
    left: dict[str, Any]
    right: dict[str, Any]
    label: str  # match | no_match
    kind: str


@dataclass(frozen=True)
class Evaluation:
    pairs: int
    true_pos: int
    false_pos: int
    false_neg: int
    true_neg: int
    false_positives: tuple[int, ...] = ()
    false_negatives: tuple[int, ...] = ()

    @property
    def precision(self) -> float:
        predicted = self.true_pos + self.false_pos
        return self.true_pos / predicted if predicted else 1.0

    @property
    def recall(self) -> float:
        actual = self.true_pos + self.false_neg
        return self.true_pos / actual if actual else 1.0

    def as_dict(self) -> dict[str, Any]:
        return {
            "pairs": self.pairs,
            "tp": self.true_pos,
            "fp": self.false_pos,
            "fn": self.false_neg,
            "tn": self.true_neg,
            "precision": round(self.precision, 4),
            "recall": round(self.recall, 4),
            "false_positives": list(self.false_positives),
            "false_negatives": list(self.false_negatives),
        }


@dataclass(frozen=True)
class Metric:
    metric: str
    value: float
    previous_value: float | None
    breached: bool


@dataclass
class MetricsResult:
    metrics: list[Metric] = field(default_factory=list)
    evaluation: Evaluation | None = None
    m06_failed: bool = False

    def by_name(self) -> dict[str, Metric]:
        return {m.metric: m for m in self.metrics}

    def as_dict(self) -> dict[str, Any]:
        return {
            "metrics": {m.metric: m.value for m in self.metrics},
            "breached": sorted(m.metric for m in self.metrics if m.breached),
            "evaluation": self.evaluation.as_dict() if self.evaluation else None,
            "m06_failed": self.m06_failed,
        }


# --------------------------------------------------------------------------- labelled set


def _side(row: Mapping[str, str], prefix: str) -> dict[str, Any]:
    def get(name: str) -> str | None:
        v = (row.get(f"{prefix}_{name}") or "").strip()
        return v or None

    return {
        "source": get("source"),
        "source_key": get("key"),
        "name": get("name"),
        "country": get("country"),
        "region": get("region"),
        "city": get("city"),
    }


def load_labelled_pairs(path: str | Path) -> list[LabelledPair]:
    file = Path(path)
    out: list[LabelledPair] = []
    with file.open(encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(line for line in fh if not line.startswith("#"))
        for row in reader:
            label = (row.get("label") or "").strip()
            if label not in LABELS:
                raise ValueError(f"{file}: pair {row.get('pair_no')}: bad label {label!r}")
            out.append(
                LabelledPair(
                    pair_no=int(row["pair_no"]),
                    left=_side(row, "left"),
                    right=_side(row, "right"),
                    label=label,
                    kind=(row.get("kind") or "").strip(),
                )
            )
    return out


def evaluate(pairs: Sequence[LabelledPair], cfg: MatchConfig, std: Standardiser) -> Evaluation:
    """Score every labelled pair with the run's config; predicted match = ``auto_match``."""
    records: list[NameRecord] = []
    candidates: list[CandidatePair] = []
    by_id: dict[str, LabelledPair] = {}
    for p in pairs:
        # Each pair gets its own keys so the same name in two pairs never mixes variants.
        sides = []
        for tag, side in (("l", p.left), ("r", p.right)):
            key = f"eval{p.pair_no}{tag}:{side['source_key']}"
            records.extend(build_records([{**side, "source_key": key}], side["source"], std))
            sides.append(f"{side['source']}:{key}")
        left, right = sorted(sides)
        pid = pair_id(left, right)
        by_id[pid] = p
        candidates.append(CandidatePair(pid, left, right, "evaluation", "evaluation"))
    scores = {s.pair_id: s for s in score_pairs(candidates, records, cfg.scoring, cfg.thresholds)}
    tp = fp = fn = tn = 0
    fps: list[int] = []
    fns: list[int] = []
    for pid, p in sorted(by_id.items(), key=lambda kv: kv[1].pair_no):
        s = scores.get(pid)
        predicted = s is not None and s.decision == "auto_match"
        actual = p.label == "match"
        if predicted and actual:
            tp += 1
        elif predicted:
            fp += 1
            fps.append(p.pair_no)
        elif actual:
            fn += 1
            fns.append(p.pair_no)
        else:
            tn += 1
    return Evaluation(len(pairs), tp, fp, fn, tn, tuple(fps), tuple(fns))


def run_evaluation(
    cfg: MatchConfig, std: Standardiser, ev: EvaluationConfig | None = None
) -> Evaluation | None:
    ev = ev or cfg.evaluation
    if not ev.labelled_pairs:
        return None
    path = Path(ev.labelled_pairs)
    if not path.is_absolute():
        path = REPO / path
    if not path.is_file():
        log.warning("labelled pairs %s not found; precision/recall not evaluated", path)
        return None
    return evaluate(load_labelled_pairs(path), cfg, std)


# --------------------------------------------------------------------------- run metrics


def previous_values(conn: psycopg.Connection, pipeline: str, run_id: int) -> dict[str, float]:
    """Metric values of the latest earlier run of this pipeline that recorded any."""
    rows = conn.execute(
        "SELECT m.metric, m.value FROM ctl.match_metrics m WHERE m.run_id = ("
        "SELECT max(m2.run_id) FROM ctl.match_metrics m2 JOIN ctl.run r ON r.run_id = m2.run_id "
        "WHERE r.pipeline_id = %s AND m2.run_id < %s)",
        (pipeline, run_id),
    ).fetchall()
    return {metric: float(value) for metric, value in rows}


def collect(
    conn: psycopg.Connection, run_id: int, candidate_pairs: int, decisions: Mapping[str, int]
) -> dict[str, float]:
    """Raw metric values from this run's tables."""
    values: dict[str, float] = {"candidate_pairs": float(candidate_pairs)}
    for source, rate in conn.execute(
        "WITH sizes AS (SELECT counterparty_id, count(*) AS n FROM silver.counterparty_xref "
        "GROUP BY counterparty_id) "
        "SELECT x.source, avg(CASE WHEN s.n > 1 THEN 1.0 ELSE 0.0 END) "
        "FROM silver.counterparty_xref x JOIN sizes s USING (counterparty_id) "
        "GROUP BY x.source ORDER BY x.source"
    ).fetchall():
        values[f"match_rate:{source}"] = round(float(rate), 4)
    auto = decisions.get("auto_match", 0)
    review = decisions.get("review", 0)
    values["auto_match_share"] = round(auto / (auto + review), 4) if auto + review else 0.0
    row = conn.execute(
        "SELECT count(*), coalesce(max(extract(epoch FROM now() - created_at)) / 86400, 0) "
        "FROM ctl.match_review WHERE status = 'open'"
    ).fetchone()
    assert row is not None
    values["review_open"] = float(row[0])
    values["review_oldest_days"] = round(float(row[1]), 2)
    sizes = [
        int(n)
        for (n,) in conn.execute(
            "SELECT count(*) FROM silver.counterparty_xref GROUP BY counterparty_id"
        ).fetchall()
    ]
    values["cluster_size_p50"] = float(statistics.median(sizes)) if sizes else 0.0
    values["cluster_size_max"] = float(max(sizes)) if sizes else 0.0
    row = conn.execute(
        "SELECT count(*) FROM silver.counterparty_xref "
        "WHERE last_changed_run_id = %s AND first_matched_run_id <> %s",
        (run_id, run_id),
    ).fetchone()
    values["ids_changed"] = float(row[0]) if row else 0.0
    return values


def bands(
    values: Mapping[str, float],
    previous: Mapping[str, float],
    cfg: MatchConfig,
) -> list[Metric]:
    ev = cfg.evaluation
    out: list[Metric] = []
    for name, value in sorted(values.items()):
        prev = previous.get(name)
        breached = False
        if name == "precision":
            breached = value < ev.min_precision
        elif name == "recall":
            breached = value < ev.min_recall
        elif name == "review_oldest_days":
            breached = value > cfg.clustering.review_stale_days
        elif name == "cluster_size_max":
            breached = value > cfg.clustering.max_cluster_size
        elif name.startswith("match_rate:") and prev is not None:
            breached = abs(value - prev) > ev.match_rate_drift
        out.append(Metric(name, value, prev, breached))
    return out


def write_metrics(conn: psycopg.Connection, run_id: int, metrics: Sequence[Metric]) -> int:
    with conn.transaction(), conn.cursor() as cur:
        cur.execute("DELETE FROM ctl.match_metrics WHERE run_id = %s", (run_id,))
        cur.executemany(
            "INSERT INTO ctl.match_metrics (run_id, metric, value, previous_value, breached) "
            "VALUES (%s, %s, %s, %s, %s)",
            [(run_id, m.metric, m.value, m.previous_value, m.breached) for m in metrics],
        )
    return len(metrics)


def run_metrics(
    conn: psycopg.Connection,
    run_id: int,
    cfg: MatchConfig,
    std: Standardiser,
    candidate_pairs: int,
    decisions: Mapping[str, int],
) -> MetricsResult:
    values = collect(conn, run_id, candidate_pairs, decisions)
    evaluation = run_evaluation(cfg, std)
    if evaluation is not None:
        values["precision"] = round(evaluation.precision, 4)
        values["recall"] = round(evaluation.recall, 4)
    metrics = bands(values, previous_values(conn, cfg.pipeline, run_id), cfg)
    write_metrics(conn, run_id, metrics)
    result = MetricsResult(metrics, evaluation)
    named = result.by_name()
    if "precision" in named and named["precision"].breached:
        result.m06_failed = True
        log.error(
            "rule M06: precision %.4f below %.2f on the labelled set (false positives: %s)",
            named["precision"].value,
            cfg.evaluation.min_precision,
            evaluation.false_positives if evaluation else (),
        )
    if "recall" in named and named["recall"].breached:
        log.warning(
            "recall %.4f below %.2f on the labelled set (false negatives: %s)",
            named["recall"].value,
            cfg.evaluation.min_recall,
            evaluation.false_negatives if evaluation else (),
        )
    return result
