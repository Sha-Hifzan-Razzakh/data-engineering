"""The run lifecycle: ``engine run`` (lock, drift, extract, silver, gold, watermark, close)."""

from de_core.engine.lock import is_locked, pipeline_lock
from de_core.engine.run import EngineResult, InjectedFailure, combine, run_pipeline
from de_core.engine.steps import GoldOutcome, GoldStep, gold_step_for, register_gold_step

__all__ = [
    "EngineResult",
    "GoldOutcome",
    "GoldStep",
    "InjectedFailure",
    "combine",
    "gold_step_for",
    "is_locked",
    "pipeline_lock",
    "register_gold_step",
    "run_pipeline",
]
