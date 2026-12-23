"""The workflow graph (SPEC section 8; policy-intel ``rag_chat/graph.py`` with plan / gather /
analyse added):

    condense -> plan -> gather -> analyse -> answer -> check -> save -> END
                                     |                           ^
                                     +---- no evidence ----------+  (no_answer, no LLM call)

* ``condense``: a follow-up becomes a standalone question (skipped without history);
* ``plan``: the planner picks steps from the query catalog, the recipe catalog and doc searches;
  a re-run replays the stored plan instead;
* ``gather``: query steps (D) run in threads and doc searches (S) run concurrently; so do
  model-written SQL steps (D too, ASSIST-10): write, check, run, one repair; a re-run replays
  the SQL the original ran;
* ``analyse``: recipe steps (M) run through the recipe runner (``triggered_by="agent"``, reused
  when the fingerprint matches). With recipe runs off, the newest stored result for the same
  params is cited, or the step is skipped with a reason;
* ``answer``: the answer engine (it also runs the figure check, SPEC 7.4);
* ``check``: gathers every check into one block (citations, figures, dropped and skipped steps,
  step errors, the evidence time stamps);
* ``save``: the analysis, its sources and its messages, in one transaction.

A failing step or node is recorded in ``errors`` and the workflow goes on with what it has;
only a failing save raises (nothing else could report the failure). Each node's time is in
``timings`` (ms). The graph runs without a checkpointer: conversations live in the store, and an
in-memory checkpointer would keep every state of every question for the life of the process.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, cast

from langgraph.graph import END, START, StateGraph
from llama_index.core.llms import LLM

from de_assist.analytics.runner import CatalogRecipeRunner
from de_assist.answer.conversation import condense, window
from de_assist.answer.engine import AnswerEngine
from de_assist.answer.prompts import NO_ANSWER_MESSAGE
from de_assist.answer.trace import as_of_summary, build_trace
from de_assist.answer.usage import Usage
from de_assist.config import AssistConfig
from de_assist.data.executor import CatalogQueryRunner
from de_assist.db.store import AnalysisDraft, AnalysisRecord, AnalysisStore
from de_assist.graph.planner import LLMPlanner, PlanOutcome, RulePlanner, validate_steps
from de_assist.graph.state import AssistState, SkippedStep, StepError
from de_assist.providers.llms import EvidenceEchoLLM, build_llm
from de_assist.retrieval.search import build_doc_index, provider_env
from de_assist.settings import AssistSettings
from de_assist.sql.errors import SqlUnavailable
from de_assist.sql.executor import FreeSqlRunner
from de_assist.sql.generate import SqlOutcome, SqlWriter, build_sql_writer, replay, write_and_run
from de_assist.types import (
    Answer,
    DocChunk,
    DocSearch,
    Evidence,
    MartResult,
    Planner,
    PlanStep,
    QueryResult,
    QueryRunner,
    RecipeRunner,
    SourceKind,
    label_evidence,
)

log = logging.getLogger(__name__)

HISTORY_EXCHANGES = 3
"""Earlier exchanges the condense and answer models see (policy-intel ``max_turns``)."""
ERROR_CHARS = 500

Node = Callable[[AssistState], Awaitable[dict[str, Any]]]


def _err(exc: BaseException) -> str:
    return f"{type(exc).__name__}: {str(exc)[:ERROR_CHARS]}"


def with_as_of(params: Mapping[str, Any], as_of: datetime | None) -> dict[str, Any]:
    """The step's params with the requested ``as_of`` added (a step's own ``as_of`` wins)."""
    out = dict(params)
    if as_of is not None and out.get("as_of") is None:
        out["as_of"] = as_of.isoformat()
    return out


def qualifies(result: QueryResult) -> bool:
    """A query result is evidence unless its source is not deployed: an empty result from a
    table that exists says something ("no failures"), a missing table says nothing."""
    return bool(result.rows) or not result.missing_sources


def _as_of_param(params: Mapping[str, Any], default: datetime | None) -> datetime | None:
    value = params.get("as_of")
    if isinstance(value, str) and value:
        return _utc(datetime.fromisoformat(value.replace("Z", "+00:00")))
    return default


def _no_evidence_answer() -> Answer:
    return Answer(
        status="no_answer",
        text=NO_ANSWER_MESSAGE,
        checks={"reason": "no_evidence", "citations": None, "figures": [], "figures_ok": None},
    )


# --------------------------------------------------------------------------- the assistant
@dataclass
class Assistant:
    """Everything one workflow run needs, and the compiled graph over it."""

    config: AssistConfig
    query_runner: QueryRunner
    recipe_runner: RecipeRunner
    doc_index: DocSearch | None
    engine: AnswerEngine
    planner: Planner
    store: AnalysisStore
    condense_llm: LLM | None = None
    clock: Callable[[], datetime] = lambda: datetime.now(UTC)
    sql_runner: FreeSqlRunner | None = None
    """Model-written SQL (ASSIST-10): set only when ``sql.enabled``."""
    sql_writer: SqlWriter | None = None

    def __post_init__(self) -> None:
        self.graph = build_graph(self)

    @property
    def sql_available(self) -> bool:
        """Model-written SQL is on and has a runner and a writer."""
        return bool(
            self.config.sql.enabled and self.sql_runner is not None and self.sql_writer is not None
        )

    @property
    def planner_name(self) -> str:
        if isinstance(self.planner, LLMPlanner):
            return "llm"
        if isinstance(self.planner, RulePlanner):
            return "rules"
        return type(self.planner).__name__

    async def ask(
        self,
        question: str,
        *,
        conversation_id: str | None = None,
        as_of: datetime | None = None,
        allow_recipe_runs: bool | None = None,
        allow_sql: bool | None = None,
    ) -> AnalysisRecord:
        """Answer one question and return the stored analysis.

        ``conversation_id`` continues a conversation (its earlier messages make a follow-up
        standalone; NotFound if unknown); without it a new conversation starts. ``as_of`` asks
        about a past time: every query and recipe step reads history up to it.
        ``allow_recipe_runs`` defaults to ``analytics.allow_recipe_runs``; ``allow_sql`` (may
        the plan fall back to model-written SQL) to ``sql.enabled``; asking for it while it is
        off raises :class:`SqlUnavailable`.
        """
        question = " ".join(question.split())
        if not question:
            raise ValueError("the question is empty")
        sql = self.allow_sql(allow_sql)
        history = (
            await asyncio.to_thread(self.store.history, conversation_id) if conversation_id else []
        )
        return await self._run(
            {
                "question": question,
                "conversation_id": conversation_id,
                "history": history,
                "as_of": _utc(as_of),
                "allow_recipe_runs": self._allow(allow_recipe_runs),
                "allow_sql": sql,
                "kind": "ask",
                "rerun_of": None,
                "fixed_plan": None,
                "fixed_question": None,
            }
        )

    async def rerun(self, analysis_id: str) -> AnalysisRecord:
        """The same question now: the stored plan replayed with its params as planned (not the
        windows they resolved to), the same ``requested_as_of``, saved with ``rerun_of``."""
        old = await asyncio.to_thread(self.store.get, analysis_id, include_trace=False)
        return await self._run(
            {
                "question": old.question,
                "conversation_id": None,
                "history": [],
                "as_of": old.requested_as_of,
                "allow_recipe_runs": self._allow(None),
                "allow_sql": self.sql_available,
                "kind": "rerun",
                "rerun_of": old.analysis_id,
                "fixed_plan": old.plan_steps(),
                "fixed_question": old.standalone_question or old.question,
            }
        )

    def compare(self, a: str, b: str) -> dict[str, Any]:
        """Per-source diff of two stored analyses (``AnalysisStore.compare``)."""
        return self.store.compare(a, b)

    def _allow(self, value: bool | None) -> bool:
        return self.config.analytics.allow_recipe_runs if value is None else value

    def allow_sql(self, value: bool | None) -> bool:
        """``allow_sql`` of a request: None means on when it is enabled."""
        if value is None:
            return self.sql_available
        if value and not self.sql_available:
            raise SqlUnavailable(
                "model-written SQL is off: set ASSIST_FREE_SQL=true (sql.enabled) to allow it"
            )
        return value

    async def _run(self, state: AssistState) -> AnalysisRecord:
        state["started_at"] = self.clock()
        state["started_perf"] = time.perf_counter()
        state["timings"] = {}
        state["errors"] = []
        out = await self.graph.ainvoke(state)
        record: AnalysisRecord = out["record"]
        return record


def _utc(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


# --------------------------------------------------------------------------- the graph
def build_graph(a: Assistant) -> Any:
    """The compiled graph over ``a``'s runners, index, engine, planner and store."""
    cfg = a.config

    def timed(name: str, fn: Node, fallback: Callable[[AssistState], dict[str, Any]]) -> Node:
        async def node(state: AssistState) -> dict[str, Any]:
            started = time.perf_counter()
            try:
                out = await fn(state)
            except Exception as exc:
                log.exception("assist workflow: node %s failed", name)
                failed = StepError(node=name, step=None, error=_err(exc))
                out = {**fallback(state), "errors": [failed]}
            out["timings"] = {name: round((time.perf_counter() - started) * 1000, 1)}
            return out

        return node

    # ----------------------------------------------------------------- condense
    async def condense_node(state: AssistState) -> dict[str, Any]:
        fixed = state.get("fixed_question")
        if fixed:
            return {"standalone_question": fixed, "condensed": None}
        turns = window(state.get("history") or [], HISTORY_EXCHANGES)
        out = await condense(a.condense_llm, turns, state["question"], max_turns=HISTORY_EXCHANGES)
        return {"standalone_question": out.question, "condensed": out}

    # ----------------------------------------------------------------- plan
    async def plan_node(state: AssistState) -> dict[str, Any]:
        fixed = state.get("fixed_plan")
        if fixed is not None:
            return {"plan": list(fixed), "plan_outcome": PlanOutcome(list(fixed), planner="replay")}
        queries, recipes = a.query_runner.catalog(), a.recipe_runner.catalog()
        question = state["standalone_question"]
        turns = window(state.get("history") or [], HISTORY_EXCHANGES)
        sql = bool(state.get("allow_sql")) and a.sql_available
        if isinstance(a.planner, LLMPlanner | RulePlanner):
            outcome = await a.planner.plan_with_trace(
                question, queries=queries, recipes=recipes, history=turns, allow_sql=sql
            )
        else:  # any other Planner: its steps are checked like the model's
            raw = await a.planner.plan(question, queries=queries, recipes=recipes, history=turns)
            steps, problems = validate_steps(
                raw,
                queries=queries,
                recipes=recipes,
                max_steps=cfg.planner.max_steps,
                allow_sql=sql,
            )
            outcome = PlanOutcome(steps, problems, planner=type(a.planner).__name__)
        return {"plan": outcome.steps, "plan_outcome": outcome}

    # ----------------------------------------------------------------- gather
    async def gather_node(state: AssistState) -> dict[str, Any]:
        as_of = state.get("as_of")
        steps = state.get("plan") or []
        q_steps = [s for s in steps if s.kind == "query"]
        d_steps = [s for s in steps if s.kind == "docs"]
        s_steps = [s for s in steps if s.kind == "sql"]
        skipped: list[SkippedStep] = []
        errors: list[StepError] = []

        async def free_sql(step: PlanStep) -> SqlOutcome:
            assert a.sql_runner is not None and a.sql_writer is not None
            at = _as_of_param(step.params, as_of)
            stored = step.params.get("sql")
            if isinstance(stored, str) and stored.strip():  # a re-run: the same SQL again
                return await replay(step.name, stored, runner=a.sql_runner, as_of=at)
            return await write_and_run(
                step.name, writer=a.sql_writer, runner=a.sql_runner, as_of=at
            )

        if s_steps and not (state.get("allow_sql") and a.sql_available):
            skipped += [
                SkippedStep(kind="sql", name=s.name, reason="model-written SQL is off")
                for s in s_steps
            ]
            s_steps = []

        async def search(step: PlanStep) -> tuple[list[DocChunk], dict[str, Any] | None]:
            assert a.doc_index is not None
            top_k = int(step.params.get("top_k") or cfg.retrieval.top_k)
            kinds = cast(list[SourceKind] | None, step.params.get("source_kinds"))
            with_trace = getattr(a.doc_index, "search_with_trace", None)
            if with_trace is not None:
                chunks, trace = await with_trace(step.name, top_k=top_k, source_kinds=kinds)
                return list(chunks), dict(trace)
            return await a.doc_index.search(step.name, top_k=top_k, source_kinds=kinds), None

        if a.doc_index is None:
            skipped += [
                SkippedStep(kind="docs", name=s.name, reason="no document index configured")
                for s in d_steps
            ]
            d_steps = []
        results = await asyncio.gather(
            *[
                asyncio.to_thread(a.query_runner.run, s.name, with_as_of(s.params, as_of))
                for s in q_steps
            ],
            *[search(s) for s in d_steps],
            *[free_sql(s) for s in s_steps],
            return_exceptions=True,
        )
        queries: list[QueryResult] = []
        generated: list[QueryResult] = []
        docs: list[DocChunk] = []
        searches: list[dict[str, Any]] = []
        sql_runs: list[dict[str, Any]] = []
        sql_usage = Usage()
        ran_sql: dict[int, str] = {}
        seen: set[str] = set()
        for step, res in zip([*q_steps, *d_steps, *s_steps], results, strict=True):
            if isinstance(res, BaseException):
                where = f"{step.kind}:{step.name}"
                errors.append(StepError(node="gather", step=where, error=_err(res)))
            elif isinstance(res, SqlOutcome):
                sql_runs.append(res.as_dict())
                sql_usage = sql_usage + res.usage
                if res.result is not None:
                    generated.append(res.result)
                    ran_sql[id(step)] = res.result.generated_sql or ""
                elif res.failure in ("no_sql", "rejected"):
                    skipped.append(SkippedStep(kind="sql", name=step.name, reason=res.reason))
                else:
                    where = f"sql:{step.name}"
                    errors.append(StepError(node="gather", step=where, error=res.reason))
            elif isinstance(res, QueryResult):
                if qualifies(res):
                    queries.append(res)
                else:
                    reason = "source not deployed: " + ", ".join(res.missing_sources)
                    skipped.append(SkippedStep(kind="query", name=step.name, reason=reason))
            else:
                chunks, trace = cast(tuple[list[DocChunk], dict[str, Any] | None], res)
                if trace is not None:
                    searches.append(trace)
                for c in chunks:
                    if c.chunk_id not in seen:
                        seen.add(c.chunk_id)
                        docs.append(c)
        out: dict[str, Any] = {
            "queries": [*queries, *generated],
            "docs": docs,
            "searches": searches,
            "skipped": skipped,
            "errors": errors,
            "sql_runs": sql_runs,
            "sql_usage": sql_usage,
        }
        if ran_sql:  # the plan keeps the SQL that ran, so a re-run replays it
            out["plan"] = [
                PlanStep(s.kind, s.name, {**s.params, "sql": ran_sql[id(s)]}, s.reason)
                if id(s) in ran_sql
                else s
                for s in steps
            ]
        return out

    # ----------------------------------------------------------------- analyse
    async def analyse_node(state: AssistState) -> dict[str, Any]:
        as_of = state.get("as_of")
        allow = state.get("allow_recipe_runs", True)
        steps = [s for s in state.get("plan") or [] if s.kind == "recipe"]
        skipped = list(state.get("skipped") or [])
        errors: list[StepError] = []

        def run(step: PlanStep) -> MartResult | None:
            params = with_as_of(step.params, as_of)
            if allow:
                return a.recipe_runner.run(step.name, params, triggered_by="agent", reuse=True)
            return a.store.latest_mart(step.name, params, row_cap=cfg.answer.store_rows)

        results = await asyncio.gather(
            *[asyncio.to_thread(run, s) for s in steps], return_exceptions=True
        )
        found: list[MartResult] = []
        created: list[int] = []
        for step, res in zip(steps, results, strict=True):
            if isinstance(res, BaseException):
                where = f"recipe:{step.name}"
                errors.append(StepError(node="analyse", step=where, error=_err(res)))
            elif res is None:
                skipped.append(
                    SkippedStep(
                        kind="recipe",
                        name=step.name,
                        reason="recipe runs are off and no stored result has these params",
                    )
                )
            else:
                found.append(res)
                if not res.reused:
                    created.append(res.recipe_run_id)
        evidence = label_evidence(state.get("queries") or [], found, state.get("docs") or [])
        return {
            "marts": found,
            "created_recipe_runs": created,
            "skipped": skipped,
            "errors": errors,
            "evidence": evidence,
        }

    def after_analyse(state: AssistState) -> str:
        return "answer" if state.get("evidence") else "save"

    # ----------------------------------------------------------------- answer, check
    async def answer_node(state: AssistState) -> dict[str, Any]:
        turns = window(state.get("history") or [], HISTORY_EXCHANGES)
        answer, generation = await a.engine.answer_with_trace(
            state["standalone_question"],
            state.get("evidence") or [],
            history=turns,
            as_of=state.get("as_of"),
        )
        return {"answer": answer, "generation": generation}

    async def check_node(state: AssistState) -> dict[str, Any]:
        return {"checks": collect_checks(state, state["answer"])}

    # ----------------------------------------------------------------- save
    async def save_node(state: AssistState) -> dict[str, Any]:
        answer = state.get("answer") or _no_evidence_answer()
        checks = state.get("checks") or collect_checks(state, answer)
        evidence = state.get("evidence") or []
        outcome = state.get("plan_outcome")
        condensed = state.get("condensed")
        estimated = bool(answer.checks.get("tokens_estimated"))
        usage = Usage(answer.tokens_in, answer.tokens_out, estimated, answer.cost_usd)
        if condensed is not None:
            usage = usage + condensed.usage
        if outcome is not None:
            usage = usage + outcome.usage
        if state.get("sql_usage") is not None:
            usage = usage + state["sql_usage"]
        recorded_at = a.clock()
        searches = state.get("searches") or []
        trace = build_trace(
            question=state["question"],
            standalone_question=state.get("standalone_question"),
            condensed=condensed,
            plan=state.get("plan") or [],
            plan_problems=outcome.problems if outcome else (),
            evidence=evidence,
            retrieval={"searches": searches} if searches else None,
            generation=state.get("generation"),
            answer=answer,
            timings_ms=state.get("timings") or {},
            recorded_at=recorded_at,
            requested_as_of=state.get("as_of"),
            kind=state.get("kind", "ask"),
            max_rows=cfg.answer.store_rows,
        )
        trace["planner"] = outcome.as_dict() if outcome else None
        trace["steps"] = {
            "skipped": list(state.get("skipped") or []),
            "errors": list(state.get("errors") or []),
        }
        if state.get("sql_runs"):
            trace["sql"] = list(state.get("sql_runs") or [])
        trace["usage_total"] = usage.as_dict()
        trace["config_hash"] = cfg.config_hash()
        node_errors = [e for e in state.get("errors") or [] if e["step"] is None]
        error = None
        if answer.status == "error" or node_errors:
            parts = [f"{e['node']}: {e['error']}" for e in node_errors]
            gen = state.get("generation")
            if gen is not None and gen.error:
                parts.append(f"answer: {gen.error}")
            error = "; ".join(parts) or None
        t0 = state.get("started_perf", time.perf_counter())
        draft = AnalysisDraft(
            question=state["question"],
            standalone_question=state.get("standalone_question"),
            answer=answer,
            plan=state.get("plan") or [],
            evidence=evidence,
            analysed_at=state["started_at"],
            checks=checks,
            trace=trace,
            conversation_id=state.get("conversation_id"),
            start_conversation=state.get("kind", "ask") == "ask",
            requested_as_of=state.get("as_of"),
            config_hash=cfg.config_hash(),
            latency_ms=round((time.perf_counter() - t0) * 1000),
            tokens_in=usage.tokens_in,
            tokens_out=usage.tokens_out,
            cost_usd=usage.cost_usd,
            rerun_of=state.get("rerun_of"),
            error=error,
            created_recipe_runs=state.get("created_recipe_runs") or [],
            store_rows=cfg.answer.store_rows,
        )
        analysis_id = await asyncio.to_thread(a.store.save_analysis, draft)
        record = await asyncio.to_thread(a.store.get, analysis_id)
        return {"analysis_id": analysis_id, "record": record, "answer": answer, "checks": checks}

    # LangGraph's node typing cannot express a node over a total=False TypedDict; checked by tests
    g: Any = StateGraph(AssistState)
    g.add_node(
        "condense",
        timed(
            "condense",
            condense_node,
            lambda s: {"standalone_question": s.get("fixed_question") or s["question"]},
        ),
    )
    g.add_node("plan", timed("plan", plan_node, lambda s: {"plan": [], "plan_outcome": None}))
    g.add_node("gather", timed("gather", gather_node, lambda s: {"queries": [], "docs": []}))
    g.add_node(
        "analyse",
        timed(
            "analyse",
            analyse_node,
            lambda s: {
                "marts": [],
                "evidence": label_evidence(s.get("queries") or [], (), s.get("docs") or []),
            },
        ),
    )
    g.add_node(
        "answer",
        timed(
            "answer",
            answer_node,
            lambda s: {
                "answer": Answer(
                    status="error", text="The answer could not be produced.", checks={}
                )
            },
        ),
    )
    g.add_node(
        "check",
        timed("check", check_node, lambda s: {"checks": dict(s["answer"].checks)}),
    )
    g.add_node("save", save_node)  # a failed save must raise: nothing else would report it
    g.add_edge(START, "condense")
    g.add_edge("condense", "plan")
    g.add_edge("plan", "gather")
    g.add_edge("gather", "analyse")
    g.add_conditional_edges("analyse", after_analyse, {"answer": "answer", "save": "save"})
    g.add_edge("answer", "check")
    g.add_edge("check", "save")
    g.add_edge("save", END)
    return g.compile()


def collect_checks(state: AssistState, answer: Answer) -> dict[str, Any]:
    """One block with every check: the engine's (citations, figures), the steps the planner
    dropped, the steps not run, step errors, and the time stamps of the evidence."""
    outcome = state.get("plan_outcome")
    evidence = state.get("evidence") or []
    out = dict(answer.checks)
    out.update(
        status=answer.status,
        planner=outcome.planner if outcome else None,
        plan_problems=list(outcome.problems) if outcome else [],
        skipped_steps=list(state.get("skipped") or []),
        step_errors=list(state.get("errors") or []),
        evidence=[_evidence_check(ev) for ev in evidence],
        as_of=as_of_summary(evidence),
    )
    return out


def _evidence_check(ev: Evidence) -> dict[str, Any]:
    """One evidence entry of the checks; ``generated: true`` only on model-written SQL rows
    (ASSIST-10), so the other entries keep their shape."""
    out: dict[str, Any] = {
        "label": ev.label,
        "kind": ev.kind,
        "reused": ev.mart.reused if ev.mart is not None else None,
    }
    if ev.query is not None and ev.query.generated_sql is not None:
        out["generated"] = True
    return out


# --------------------------------------------------------------------------- building
def build_assistant(
    config: AssistConfig,
    settings: AssistSettings,
    *,
    query_runner: QueryRunner | None = None,
    recipe_runner: RecipeRunner | None = None,
    doc_index: DocSearch | None = None,
    llm: LLM | None = None,
    planner_llm: LLM | None = None,
    store: AnalysisStore | None = None,
    clock: Callable[[], datetime] | None = None,
    sql_runner: FreeSqlRunner | None = None,
    sql_writer: SqlWriter | None = None,
    sql_hook: Callable[[str], bool] | None = None,
) -> Assistant:
    """An :class:`Assistant` for the config's profile; anything given replaces what the config
    would build (tests pass fakes, the API passes runners over its connection pools).

    Defaults: queries read ``INSPECT_DSN`` (read-only); recipe runs and the store write
    ``ASSIST_DSN``; the document index and the models come from the config. The planner is the
    rule planner when the planner model is the offline fake (it answers, it cannot plan), else
    the LLM planner with the rules as its fallback (``planner.fallback_to_rules``).

    Model-written SQL (``sql.enabled``): the runner reads through the query runner's connection
    (it must be a ``CatalogQueryRunner``, else pass ``sql_runner``); the writer is ``sql.llm``
    or the planner model, the scripted fake offline. ``sql_hook`` is the rule planner's test
    hook (it never plans SQL otherwise).
    """
    env = provider_env(settings)
    qr: QueryRunner = query_runner or CatalogQueryRunner.from_env()
    write_dsn = settings.write_dsn
    if store is None:
        if not write_dsn:
            raise ValueError("the assistant needs ASSIST_DSN (or E1BANK_DSN) for its store")
        store = AnalysisStore(write_dsn)
    if recipe_runner is None:
        if not write_dsn:
            raise ValueError("the assistant needs ASSIST_DSN (or E1BANK_DSN) for recipe runs")
        recipe_runner = CatalogRecipeRunner(qr, write_dsn, row_cap=config.answer.store_rows)
    if doc_index is None:
        doc_index = build_doc_index(config, settings)
    answer_llm = llm or build_llm(config.llm, env=env)
    rules = RulePlanner(max_steps=config.planner.max_steps, sql_hook=sql_hook)
    if config.sql.enabled:
        if sql_runner is None and isinstance(qr, CatalogQueryRunner):
            sql_runner = FreeSqlRunner(qr, config.sql)
        if sql_writer is None:
            sql_writer = build_sql_writer(config, env=env, clock=clock)
    else:
        sql_runner = sql_writer = None
    planner: Planner
    if planner_llm is not None:
        plan_model: LLM | None = planner_llm
    elif config.planner_model.provider == "fake":
        plan_model = None
    else:
        plan_model = build_llm(config.planner_model, env=env) if config.planner_llm else answer_llm
    if plan_model is None:
        planner = rules
    else:
        planner = LLMPlanner(
            plan_model,
            max_steps=config.planner.max_steps,
            prompt_version=config.planner.prompt_version,
            fallback=rules if config.planner.fallback_to_rules else None,
            clock=clock,
        )
    engine = AnswerEngine(
        answer_llm,
        prompt_version=config.answer.prompt_version,
        prompt_rows=config.answer.prompt_rows,
        strict_citations=config.answer.strict_citations,
    )
    return Assistant(
        config=config,
        query_runner=qr,
        recipe_runner=recipe_runner,
        doc_index=doc_index,
        engine=engine,
        planner=planner,
        store=store,
        # the offline fake answers from evidence; it cannot rewrite a follow-up
        condense_llm=None if isinstance(answer_llm, EvidenceEchoLLM) else answer_llm,
        clock=clock or (lambda: datetime.now(UTC)),
        sql_runner=sql_runner,
        sql_writer=sql_writer,
    )


__all__ = [
    "Assistant",
    "SqlUnavailable",
    "build_assistant",
    "build_graph",
    "collect_checks",
    "qualifies",
    "with_as_of",
]
