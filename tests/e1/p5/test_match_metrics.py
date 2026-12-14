"""The labelled-pair regression (rule M06) and metric bands, without a database."""

from __future__ import annotations

import csv
import importlib.util
from collections import Counter
from pathlib import Path

import pytest

pytest.importorskip("rapidfuzz")

from e1.p5.match_config import EvaluationConfig
from e1.p5.metrics import bands, evaluate, load_labelled_pairs, run_evaluation
from tests.e1.p5.match_fixtures import config, std

FIXTURES = Path(__file__).with_name("fixtures")
CSV = FIXTURES / "labelled_pairs.csv"


def test_labelled_set_shape() -> None:
    pairs = load_labelled_pairs(CSV)
    assert len(pairs) == 200
    assert len({p.pair_no for p in pairs}) == 200
    labels = Counter(p.label for p in pairs)
    assert labels["match"] >= 80 and labels["no_match"] >= 80
    assert {p.kind for p in pairs} >= {"variant", "typo", "shared_first_token"}


def test_labelled_set_matches_its_generator() -> None:
    spec = importlib.util.spec_from_file_location("build", FIXTURES / "build_labelled_pairs.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    with CSV.open(encoding="utf-8", newline="") as fh:
        stored = list(csv.DictReader(line for line in fh if not line.startswith("#")))
    built = [{k: str(v) for k, v in row.items()} for row in module.build()]
    assert stored == built


def test_precision_and_recall_meet_their_bands() -> None:
    result = run_evaluation(config(), std())
    assert result is not None and result.pairs == 200
    assert result.precision >= 0.95, result.as_dict()
    assert result.recall >= 0.85, result.as_dict()


def test_a_looser_threshold_breaks_precision() -> None:
    loose = config().model_copy(
        update={"thresholds": config().thresholds.model_copy(update={"auto_match": 0.81})}
    )
    result = evaluate(load_labelled_pairs(CSV), loose, std())
    assert result.precision < 0.95  # the regression catches a bad threshold change


def test_missing_file_skips_evaluation(tmp_path: Path) -> None:
    ev = EvaluationConfig(labelled_pairs=str(tmp_path / "missing.csv"))
    assert run_evaluation(config(), std(), ev) is None
    assert run_evaluation(config(), std(), EvaluationConfig(labelled_pairs=None)) is None


def test_bands() -> None:
    cfg = config()
    values = {
        "precision": 0.94,
        "recall": 0.9,
        "review_oldest_days": 15.0,
        "cluster_size_max": 3.0,
        "match_rate:fdic": 0.5,
        "candidate_pairs": 10.0,
    }
    out = {m.metric: m for m in bands(values, {"match_rate:fdic": 0.8}, cfg)}
    assert out["precision"].breached and not out["recall"].breached
    assert out["review_oldest_days"].breached and not out["cluster_size_max"].breached
    assert out["match_rate:fdic"].breached and out["match_rate:fdic"].previous_value == 0.8
    assert not out["candidate_pairs"].breached
