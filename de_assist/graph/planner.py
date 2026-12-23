"""Planners: which queries, recipes and doc searches answer a question (SPEC section 8, ``plan``).

Two planners, one contract (:class:`~de_assist.types.Planner`, plus ``plan_with_trace`` for the
workflow's trace):

* :class:`LLMPlanner` asks the planner model with the ``plan.v1`` prompt (ASSIST-05's
  ``build_plan_prompt`` / ``parse_plan``), then checks every step against the catalogs. A step
  with an unknown name or params its model refuses is dropped, and the reason kept: the plan is
  never trusted just because the model wrote it. When the call fails, or nothing valid is left,
  it falls back to the rule planner (``planner.fallback_to_rules``).
* :class:`RulePlanner` maps keywords to steps. It is the offline planner (the evidence-echo LLM
  answers but cannot plan) and the fallback. Deterministic, so tests can name the steps a
  question gets.

Both return params as JSON-safe mappings, exactly as planned: the workflow adds the requested
``as_of`` at run time, and a re-run replays these params (not the window a query resolved them
to), so "the same question now" reads the current window.
"""

from __future__ import annotations

import json
import re
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, get_args

from llama_index.core.base.llms.types import ChatMessage, MessageRole
from llama_index.core.llms import LLM

from de_assist.analytics.recipe import RecipeError
from de_assist.analytics.recipe import registry as recipe_registry
from de_assist.answer import prompts
from de_assist.answer.usage import Usage, llm_usage
from de_assist.data.catalog import QUERIES
from de_assist.data.errors import DataQueryError
from de_assist.data.executor import validate_params
from de_assist.types import PlanStep, QuerySpec, RecipeSpec, SourceKind, Turn

DOC_PARAMS = frozenset({"top_k", "source_kinds"})
"""The only params a ``docs`` step takes."""
SQL_PARAMS = frozenset({"sql", "as_of"})
"""The only params an ``sql`` step takes: the SQL a re-run replays, and an as-of time."""
SQL_OFF = "model-written SQL is off (sql.enabled / ASSIST_FREE_SQL)"
SQL_NOT_FALLBACK = "model-written SQL is only the fallback: a named query or recipe was planned"
MAX_DOC_TOP_K = 20
SOURCE_KINDS = frozenset(get_args(SourceKind))

#: Short pipeline names people use. P2 is three pipelines (FDIC, CFPB, DLD), so it maps to none.
PIPELINE_ALIASES: Mapping[str, str] = {
    "p1": "e1_p1_core_banking",
    "p5": "e1_p5_counterparty_match",
}


# --------------------------------------------------------------------------- outcome
@dataclass
class PlanOutcome:
    """What the plan node did: the steps, what was dropped and why, which planner decided."""

    steps: list[PlanStep]
    problems: list[str] = field(default_factory=list)
    planner: str = "rules"
    """``rules``, ``llm``, or ``llm>rules`` when the model failed and the rules planned."""
    prompt_version: str | None = None
    prompt_sha256: str | None = None
    raw: str | None = None
    usage: Usage = field(default_factory=Usage)
    error: str | None = None
    ms: float = 0.0

    def as_dict(self) -> dict[str, Any]:
        return {
            "planner": self.planner,
            "steps": [
                {"kind": s.kind, "name": s.name, "params": dict(s.params), "reason": s.reason}
                for s in self.steps
            ],
            "problems": list(self.problems),
            "prompt_version": self.prompt_version,
            "prompt_sha256": self.prompt_sha256,
            "raw": self.raw,
            "usage": self.usage.as_dict(),
            "error": self.error,
            "ms": self.ms,
        }


# --------------------------------------------------------------------------- validation
def _props(schema: Mapping[str, Any]) -> set[str]:
    props = schema.get("properties")
    return set(props) if isinstance(props, Mapping) else set()


def _json_safe(params: Mapping[str, Any]) -> dict[str, Any]:
    """Params as they are stored in ``assist.analysis.plan`` (datetimes as ISO strings)."""
    out: dict[str, Any] = json.loads(json.dumps(dict(params), default=_iso, sort_keys=True))
    return out


def _iso(value: Any) -> str:
    if isinstance(value, datetime):
        return value.isoformat()
    return str(value)


def _check_query(step: PlanStep, specs: Mapping[str, QuerySpec]) -> str | None:
    if step.name not in specs:
        return f"unknown query {step.name!r}"
    entry = QUERIES.get(step.name)
    if entry is not None:  # a catalog query: its params model decides
        try:
            validate_params(entry, step.params)
        except DataQueryError as exc:
            return f"bad params: {exc}"
        return None
    unknown = set(step.params) - _props(specs[step.name].params_schema)
    return f"unknown params {sorted(unknown)}" if unknown else None


def _check_recipe(step: PlanStep, specs: Mapping[str, RecipeSpec]) -> str | None:
    if step.name not in specs:
        return f"unknown recipe {step.name!r}"
    known = recipe_registry().get(step.name)
    if known is not None:
        try:
            known.parse_params(step.params)
        except RecipeError as exc:
            return f"bad params: {exc}"
        return None
    unknown = set(step.params) - _props(specs[step.name].params_schema)
    return f"unknown params {sorted(unknown)}" if unknown else None


def _check_docs(step: PlanStep) -> str | None:
    unknown = set(step.params) - DOC_PARAMS
    if unknown:
        return f"unknown params {sorted(unknown)} (docs take top_k, source_kinds)"
    top_k = step.params.get("top_k")
    if top_k is not None and not (isinstance(top_k, int) and 1 <= top_k <= MAX_DOC_TOP_K):
        return f"top_k must be an integer from 1 to {MAX_DOC_TOP_K}"
    kinds = step.params.get("source_kinds")
    if kinds is not None and not (
        isinstance(kinds, list) and kinds and all(k in SOURCE_KINDS for k in kinds)
    ):
        return f"source_kinds must be a list of {sorted(SOURCE_KINDS)}"
    return None


def _check_sql(step: PlanStep, allow_sql: bool) -> str | None:
    if not allow_sql:
        return SQL_OFF
    if not step.name.strip():
        return "empty question"
    unknown = set(step.params) - SQL_PARAMS
    if unknown:
        return f"unknown params {sorted(unknown)} (sql takes none)"
    if "sql" in step.params and not isinstance(step.params["sql"], str):
        return "sql must be text"
    return None


def validate_steps(
    steps: Sequence[PlanStep],
    *,
    queries: Sequence[QuerySpec],
    recipes: Sequence[RecipeSpec],
    max_steps: int = 6,
    allow_sql: bool = False,
) -> tuple[list[PlanStep], list[str]]:
    """The steps that fit the catalogs, and one reason per dropped step.

    A step is dropped when its name is not in the catalog the runner offers, when its params
    model refuses its params (unknown names, wrong types, ``since`` after ``until``), when it
    repeats an earlier step, or when ``max_steps`` are already kept. An ``sql`` step
    (model-written SQL, ASSIST-10) needs ``allow_sql``; it is the fallback, so it is dropped
    when the plan also has a query or recipe step, and only one is kept.
    """
    q_specs = {s.name: s for s in queries}
    r_specs = {s.name: s for s in recipes}
    kept: list[PlanStep] = []
    problems: list[str] = []
    seen: set[str] = set()
    for i, step in enumerate(steps):
        where = f"step {i} ({step.kind} {step.name!r})"
        if step.kind == "query":
            reason = _check_query(step, q_specs)
        elif step.kind == "recipe":
            reason = _check_recipe(step, r_specs)
        elif step.kind == "docs":
            reason = None if step.name.strip() else "empty search text"
            reason = reason or _check_docs(step)
        elif step.kind == "sql":
            reason = _check_sql(step, allow_sql)
            if reason is None and any(k.kind == "sql" for k in kept):
                reason = "only one model-written SQL step per question"
        else:
            reason = f"unknown kind {step.kind!r}"
        if reason is not None:
            problems.append(f"{where}: {reason}")
            continue
        try:
            params = _json_safe(step.params)
        except (TypeError, ValueError) as exc:
            problems.append(f"{where}: params are not JSON: {exc}")
            continue
        key = json.dumps([step.kind, step.name, params], sort_keys=True)
        if key in seen:
            problems.append(f"{where}: duplicate of an earlier step")
            continue
        if len(kept) >= max_steps:
            problems.append(f"{where}: more than {max_steps} steps")
            continue
        seen.add(key)
        kept.append(PlanStep(step.kind, step.name, params, step.reason))
    if any(s.kind == "sql" for s in kept) and any(s.kind in ("query", "recipe") for s in kept):
        problems += [f"sql {s.name!r}: {SQL_NOT_FALLBACK}" for s in kept if s.kind == "sql"]
        kept = [s for s in kept if s.kind != "sql"]
    return kept, problems


# --------------------------------------------------------------------------- rules
@dataclass(frozen=True)
class Topic:
    """Keywords and the evidence they call for: raw rows (queries) and processed rows (recipes)."""

    name: str
    pattern: re.Pattern[str]
    queries: tuple[str, ...] = ()
    recipes: tuple[str, ...] = ()
    pipeline_scoped: bool = True
    """Pass the pipeline the question names (ctl topics); business data has no pipeline."""


def _rx(text: str) -> re.Pattern[str]:
    return re.compile(text, re.IGNORECASE)


TOPICS: tuple[Topic, ...] = (
    Topic("failures", _rx(r"\b(fail\w*|errors?|broke\w*|crash\w*)\b"), ("failed_steps",)),
    Topic(
        "reliability",
        _rx(r"\b(reliab\w*|success\w*|runs?|uptime)\b"),
        ("run_list",),
        ("run_reliability_daily",),
    ),
    Topic(
        "durations",
        _rx(r"\b(durations?|slow\w*|took|steps?|p50|p95|latency)\b"),
        ("step_durations",),
        ("step_duration_profile",),
    ),
    Topic(
        "quarantine",
        _rx(r"\b(quarantin\w*|rules?|reject\w*|invalid)\b"),
        ("quarantine_by_rule",),
        ("quarantine_trend",),
    ),
    Topic(
        "freshness",
        _rx(r"\b(fresh\w*|stale|late|lag\w*|watermarks?|sla|up to date)\b"),
        ("freshness",),
        ("freshness_sla",),
    ),
    Topic(
        "reconciliation",
        _rx(r"\b(reconcil\w*|mismatch\w*)\b"),
        ("reconciliation",),
        ("reconciliation_health",),
    ),
    Topic(
        "observations",
        _rx(r"\b(breach\w*|anomal\w*|observation\w*|volumes?)\b"),
        ("observation_breaches",),
    ),
    Topic(
        "balances",
        _rx(r"\b(balances?|accounts?)\b"),
        ("account_month",),
        ("account_balance_trend",),
        pipeline_scoped=False,
    ),
    Topic(
        "complaints",
        _rx(r"\b(complaints?|cfpb)\b"),
        ("complaint_month",),
        ("complaint_trend",),
        pipeline_scoped=False,
    ),
    Topic(
        "banks",
        _rx(r"\b(banks?|fdic|assets|deposits|quarters?)\b"),
        ("bank_quarter",),
        ("bank_quarter_movers",),
        pipeline_scoped=False,
    ),
    Topic(
        "mortgages",
        _rx(r"\b(mortgages?|dld|propert\w*)\b"),
        ("dubai_mortgage_month",),
        pipeline_scoped=False,
    ),
    Topic("matching", _rx(r"\b(matching|golden|counterpart\w*|precision)\b"), ("match_metrics",)),
    Topic("status", _rx(r"\b(status|overview|health|pipelines)\b"), ("pipelines_status",)),
)

_DOCS = _rx(
    r"\b(how|why|what is|what are|what does|explain\w*|mean\w*|runbooks?|fix\w*|procedures?|"
    r"guides?|configur\w*|documented)\b"
)
_LAST_DAYS = _rx(r"\b(?:last|past)\s+(\d{1,4})\s+days?\b")
_WEEK = _rx(r"\b(?:this|last|past)\s+week\b")
_MONTH = _rx(r"\b(?:this|last|past)\s+month\b")
_DAY = _rx(r"\b(?:today|last\s+24\s+hours)\b")
_PIPELINE = _rx(r"\b(e1_[a-z0-9_]+)\b")
_ALIAS = _rx(r"\b(p[1-5])\b")


def question_days(question: str) -> int | None:
    """The window a question names ("last 14 days", "this week"), in days, or None."""
    m = _LAST_DAYS.search(question)
    if m:
        return max(1, min(int(m.group(1)), 366))
    if _DAY.search(question):
        return 1
    if _WEEK.search(question):
        return 7
    if _MONTH.search(question):
        return 30
    return None


def question_pipeline(question: str) -> str | None:
    """The pipeline a question names: an id (``e1_p1_core_banking``) or an alias (``P1``)."""
    m = _PIPELINE.search(question)
    if m:
        return m.group(1).lower()
    a = _ALIAS.search(question)
    return PIPELINE_ALIASES.get(a.group(1).lower()) if a else None


class RulePlanner:
    """Keywords -> steps. Offline planner and the LLM planner's fallback.

    Each topic whose keywords the question holds adds its queries (raw rows) and recipes
    (processed rows), with the pipeline and the window the question names where the step takes
    them. A how / why / what-is question, or one no topic matches, adds a doc search with the
    question as its text. At most ``max_steps`` steps, in topic order.

    It never plans model-written SQL by itself. ``sql_hook`` is a test hook: when it says yes
    for a question that no topic matches and SQL is allowed, an ``sql`` step is planned (with
    the doc search), as the LLM planner would.
    """

    name = "rules"

    def __init__(
        self, *, max_steps: int = 6, sql_hook: Callable[[str], bool] | None = None
    ) -> None:
        self.max_steps = max_steps
        self.sql_hook = sql_hook

    async def plan(
        self,
        question: str,
        *,
        queries: Sequence[QuerySpec],
        recipes: Sequence[RecipeSpec],
        history: Sequence[Turn] = (),
    ) -> list[PlanStep]:
        return self.plan_steps(question, queries=queries, recipes=recipes).steps

    async def plan_with_trace(
        self,
        question: str,
        *,
        queries: Sequence[QuerySpec],
        recipes: Sequence[RecipeSpec],
        history: Sequence[Turn] = (),
        allow_sql: bool = False,
    ) -> PlanOutcome:
        return self.plan_steps(question, queries=queries, recipes=recipes, allow_sql=allow_sql)

    def plan_steps(
        self,
        question: str,
        *,
        queries: Sequence[QuerySpec],
        recipes: Sequence[RecipeSpec],
        allow_sql: bool = False,
    ) -> PlanOutcome:
        started = time.perf_counter()
        q_props = {s.name: _props(s.params_schema) for s in queries}
        r_props = {s.name: _props(s.params_schema) for s in recipes}
        days = question_days(question)
        pipeline = question_pipeline(question)

        def params(props: set[str], topic: Topic) -> dict[str, Any]:
            out: dict[str, Any] = {}
            if pipeline and topic.pipeline_scoped and "pipeline_id" in props:
                out["pipeline_id"] = pipeline
            if days is not None and "days" in props:
                out["days"] = days
            return out

        steps: list[PlanStep] = []
        matched = [t for t in TOPICS if t.pattern.search(question)]
        for topic in matched:
            for name in topic.queries:
                if name in q_props:
                    steps.append(
                        PlanStep(
                            "query",
                            name,
                            params(q_props[name], topic),
                            f"raw rows for {topic.name}",
                        )
                    )
            for name in topic.recipes:
                if name in r_props:
                    steps.append(
                        PlanStep(
                            "recipe",
                            name,
                            params(r_props[name], topic),
                            f"processed {topic.name} figures",
                        )
                    )
        if not steps and allow_sql and self.sql_hook is not None and self.sql_hook(question):
            text = " ".join(question.split())
            steps.append(PlanStep("sql", text, {}, "no named query fits (test hook)"))
        wants_docs = bool(_DOCS.search(question)) or not steps
        if wants_docs:
            docs = PlanStep("docs", " ".join(question.split()), {}, "what the docs say")
            # keep room for the doc search: a how/why question needs the passage most
            steps = [*steps[: self.max_steps - 1], docs]
        kept, problems = validate_steps(
            steps, queries=queries, recipes=recipes, max_steps=self.max_steps, allow_sql=allow_sql
        )
        return PlanOutcome(
            kept,
            problems,
            planner="rules",
            ms=round((time.perf_counter() - started) * 1000, 1),
        )


# --------------------------------------------------------------------------- LLM
class LLMPlanner:
    """The planner model picks the steps (``plan.v1``); every step is checked before use.

    With model-written SQL allowed (ASSIST-10) the prompt is ``sql_prompt_version``
    (``plan.v2``), which offers the ``sql`` step kind as a last resort; otherwise
    ``prompt_version``, so plans without SQL keep their prompt."""

    name = "llm"

    def __init__(
        self,
        llm: LLM,
        *,
        max_steps: int = 6,
        prompt_version: str = "plan.v1",
        fallback: RulePlanner | None = None,
        clock: Callable[[], datetime] | None = None,
        sql_prompt_version: str = "plan.v2",
    ) -> None:
        prompts.get(prompt_version)  # unknown versions fail at construction
        prompts.get(sql_prompt_version)
        self.llm = llm
        self.max_steps = max_steps
        self.prompt_version = prompt_version
        self.sql_prompt_version = sql_prompt_version
        self.fallback = fallback
        self.clock = clock or (lambda: datetime.now(UTC))

    async def plan(
        self,
        question: str,
        *,
        queries: Sequence[QuerySpec],
        recipes: Sequence[RecipeSpec],
        history: Sequence[Turn] = (),
    ) -> list[PlanStep]:
        out = await self.plan_with_trace(
            question, queries=queries, recipes=recipes, history=history
        )
        return out.steps

    async def plan_with_trace(
        self,
        question: str,
        *,
        queries: Sequence[QuerySpec],
        recipes: Sequence[RecipeSpec],
        history: Sequence[Turn] = (),
        allow_sql: bool = False,
    ) -> PlanOutcome:
        started = time.perf_counter()
        rendered = prompts.build_plan_prompt(
            question,
            queries,
            recipes,
            now=self.clock(),
            history=history,
            max_steps=self.max_steps,
            version=self.sql_prompt_version if allow_sql else self.prompt_version,
        )
        out = PlanOutcome(
            [], planner="llm", prompt_version=rendered.version, prompt_sha256=rendered.sha256
        )
        try:
            response = await self.llm.achat(
                [
                    ChatMessage(role=MessageRole.SYSTEM, content=rendered.system),
                    ChatMessage(role=MessageRole.USER, content=rendered.user),
                ]
            )
            out.raw = response.message.content or ""
            out.usage = llm_usage(response, [rendered.system, rendered.user], out.raw)
            parsed, problems = prompts.parse_plan(out.raw, max_steps=self.max_steps)
            out.steps, more = validate_steps(
                parsed,
                queries=queries,
                recipes=recipes,
                max_steps=self.max_steps,
                allow_sql=allow_sql,
            )
            out.problems = [*problems, *more]
        except Exception as exc:  # the model or its reply failed: fall back, never crash
            out.error = f"{type(exc).__name__}: {str(exc)[:300]}"
        if not out.steps and self.fallback is not None:
            fb = self.fallback.plan_steps(
                question, queries=queries, recipes=recipes, allow_sql=allow_sql
            )
            out.steps = fb.steps
            out.problems = [*out.problems, *fb.problems]
            out.planner = "llm>rules"
            out.error = out.error or "the planner model returned no valid step"
        out.ms = round((time.perf_counter() - started) * 1000, 1)
        return out
