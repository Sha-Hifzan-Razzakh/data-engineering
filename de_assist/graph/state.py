"""State of one pass through the workflow graph (SPEC section 8).

LangGraph merges what each node returns into the state. Most keys are written by one node only
and simply replaced; ``timings`` and ``errors`` are written by every node, so they carry
reducers that merge instead of overwrite (a node never has to read them to add its own entry).

The state holds Python objects (``QueryResult``, ``MartResult``, ``Answer``): the graph runs
without a checkpointer, because the analysis store persists what must outlive the call.
"""

from __future__ import annotations

import operator
from collections.abc import Mapping
from datetime import datetime
from typing import Annotated, Any, Literal, TypedDict

# Imported at run time, not under TYPE_CHECKING: LangGraph resolves the annotations of the state
# to find each key's reducer.
from de_assist.answer.conversation import Condensed
from de_assist.answer.engine import AnswerTrace
from de_assist.answer.usage import Usage
from de_assist.db.store import AnalysisRecord
from de_assist.graph.planner import PlanOutcome
from de_assist.types import Answer, DocChunk, Evidence, MartResult, PlanStep, QueryResult, Turn

Kind = Literal["ask", "rerun"]


def merge_timings(left: Mapping[str, float], right: Mapping[str, float]) -> dict[str, float]:
    """Per-node milliseconds: every node adds its own key."""
    return {**left, **right}


class StepError(TypedDict):
    """A node or one of its steps failed; the workflow went on without it."""

    node: str
    step: str | None
    error: str


class SkippedStep(TypedDict):
    """A planned step that was not run, and why (no stored result, recipe runs off, ...)."""

    kind: str
    name: str
    reason: str


class AssistState(TypedDict, total=False):
    # --- input
    question: str
    """As asked (for a re-run: the original question)."""
    conversation_id: str | None
    history: list[Turn]
    as_of: datetime | None
    """The time the question is about; passed to every query and recipe step as ``as_of``."""
    allow_recipe_runs: bool
    allow_sql: bool
    """May the plan use model-written SQL (ASSIST-10; only when ``sql.enabled``)."""
    kind: Kind
    rerun_of: str | None
    fixed_plan: list[PlanStep] | None
    """A re-run replays the original plan instead of planning again."""
    fixed_question: str | None
    """A re-run's standalone question (no condensing)."""
    started_at: datetime
    """When the analysis started (``assist.analysis.analysed_at``)."""
    started_perf: float
    """``time.perf_counter()`` at the start, for the analysis latency."""

    # --- condense, plan
    standalone_question: str
    condensed: Condensed | None
    plan: list[PlanStep]
    plan_outcome: PlanOutcome | None

    # --- gather, analyse
    queries: list[QueryResult]
    docs: list[DocChunk]
    searches: list[dict[str, Any]]
    """Retrieval trace of every doc search (dense / sparse / fused rankings)."""
    marts: list[MartResult]
    created_recipe_runs: list[int]
    """Recipe runs this analysis computed (not reused): they get ``recipe_run.analysis_id``."""
    skipped: list[SkippedStep]
    sql_runs: list[dict[str, Any]]
    """Every model-written SQL step: its attempts (SQL, problems, errors), for the trace."""
    sql_usage: Usage
    evidence: list[Evidence]

    # --- answer, check
    answer: Answer
    generation: AnswerTrace | None
    checks: dict[str, Any]

    # --- bookkeeping (every node)
    timings: Annotated[dict[str, float], merge_timings]
    errors: Annotated[list[StepError], operator.add]

    # --- save
    analysis_id: str
    record: AnalysisRecord
