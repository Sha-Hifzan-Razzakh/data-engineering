"""Shared contracts of de_assist (docs/assist/SPEC.md section 3).

Every module of the package codes against these types; nothing else redefines them. Timestamps
are timezone-aware UTC datetimes; values inside ``rows`` are JSON-safe (see
``de_core.inspect.db.jsonable``).
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal, Protocol

EvidenceKind = Literal["query", "mart", "doc"]
#: Label prefix per evidence kind: D1… raw query rows, M1… mart rows, S1… document passages.
LABEL_PREFIX: Mapping[EvidenceKind, str] = {"query": "D", "mart": "M", "doc": "S"}

SourceKind = Literal["guide", "runbook", "spec", "contract", "dag", "readme", "other"]
TriggeredBy = Literal["ui", "api", "cli", "airflow", "agent"]
AnswerStatus = Literal["answered", "partial", "no_answer", "flagged", "error"]
StepKind = Literal["query", "recipe", "docs", "sql"]
"""``sql`` (ASSIST-10): model-written, read-only SQL, only when no named query or recipe fits."""

Row = tuple[Any, ...]


@dataclass(frozen=True)
class AsOf:
    """When a piece of evidence was read and how current its data was."""

    analysed_at: datetime
    """When the query or recipe ran."""
    data_as_of: datetime | None = None
    """When the data it read was last written (run ``ended_at`` or ``max(_updated_at)``)."""
    business_as_of: datetime | None = None
    """Latest business time covered (replay clock, last month or quarter), when known."""
    run_ids: tuple[int, ...] = ()
    """``ctl.run`` ids the rows come from."""


@dataclass(frozen=True)
class QuerySpec:
    """One named, read-only query of the catalog (SPEC section 4.1)."""

    name: str
    description: str
    params_schema: Mapping[str, Any]
    """JSON schema of the params model (what the planner and the API see)."""
    columns: tuple[str, ...]
    sources: tuple[str, ...]
    grain: str


@dataclass(frozen=True)
class QueryResult:
    """One execution of a named query: the raw, unprocessed numbers."""

    name: str
    params: Mapping[str, Any]
    columns: tuple[str, ...]
    rows: tuple[Row, ...]
    row_count: int
    """Rows the query returned before the cap."""
    truncated: bool
    as_of: AsOf
    sql_sha256: str
    missing_sources: tuple[str, ...] = ()
    """Source tables that do not exist in this database (the result is then empty)."""
    generated_sql: str | None = None
    """The validated SQL a model wrote (``name == "free_sql"``, ASSIST-10); None for the named
    queries of the catalog. Such rows are less certain than a reviewed query's."""

    @property
    def generated(self) -> bool:
        return self.generated_sql is not None


@dataclass(frozen=True)
class RecipeSpec:
    """One analytics recipe (SPEC section 5)."""

    name: str
    version: str
    description: str
    mart: str
    """Mart table, schema-qualified (``analytics.run_reliability_daily``)."""
    inputs: tuple[str, ...]
    """Names of the queries it reads."""
    key: tuple[str, ...]
    columns: tuple[str, ...]
    """Recipe columns of the mart, after the standard columns, in table order."""
    params_schema: Mapping[str, Any]
    schedule: str | None = None


@dataclass(frozen=True)
class MartResult:
    """One recipe run (fresh or reused): processed, analysed rows."""

    recipe: str
    version: str
    params: Mapping[str, Any]
    recipe_run_id: int
    reused: bool
    """True when a stored run with the same fingerprint was returned instead of computing."""
    columns: tuple[str, ...]
    rows: tuple[Row, ...]
    row_count: int
    truncated: bool
    as_of: AsOf
    """``analysed_at`` is when the recipe ran, not when it was reused."""
    mart: str


@dataclass(frozen=True)
class DocChunk:
    """One retrieved document passage."""

    chunk_id: str
    doc_key: str
    """Repo-relative path."""
    doc_version: str
    """sha256 of the file content."""
    source_kind: SourceKind
    section: str | None
    text: str
    score: float | None
    indexed_at: datetime
    commit_sha: str | None = None


@dataclass(frozen=True)
class Evidence:
    """One labelled piece of evidence given to the answer model."""

    label: str
    kind: EvidenceKind
    query: QueryResult | None = None
    mart: MartResult | None = None
    doc: DocChunk | None = None

    def as_of(self) -> AsOf | None:
        if self.query is not None:
            return self.query.as_of
        if self.mart is not None:
            return self.mart.as_of
        if self.doc is not None:
            return AsOf(analysed_at=self.doc.indexed_at)
        return None


@dataclass(frozen=True)
class PlanStep:
    """One step the planner chose."""

    kind: StepKind
    name: str
    """Query or recipe name; for ``docs`` the search text; for ``sql`` the question to answer."""
    params: Mapping[str, Any] = field(default_factory=dict)
    reason: str = ""


@dataclass(frozen=True)
class Claim:
    text: str
    sources: tuple[str, ...]
    issues: tuple[str, ...] = ()
    """For example ``unsupported_figure:12.5``."""


@dataclass(frozen=True)
class Answer:
    status: AnswerStatus
    text: str
    claims: tuple[Claim, ...] = ()
    used_labels: tuple[str, ...] = ()
    checks: Mapping[str, Any] = field(default_factory=dict)
    model: str | None = None
    prompt_version: str | None = None
    tokens_in: int = 0
    tokens_out: int = 0
    cost_usd: float = 0.0
    latency_ms: int = 0


@dataclass(frozen=True)
class Turn:
    """One earlier message of a conversation."""

    role: Literal["user", "assistant"]
    text: str


class QueryRunner(Protocol):
    def catalog(self) -> Sequence[QuerySpec]: ...

    def run(self, name: str, params: Mapping[str, Any]) -> QueryResult: ...


class RecipeRunner(Protocol):
    def catalog(self) -> Sequence[RecipeSpec]: ...

    def run(
        self,
        name: str,
        params: Mapping[str, Any],
        *,
        triggered_by: TriggeredBy,
        analysis_id: str | None = None,
        reuse: bool = True,
    ) -> MartResult: ...


class DocSearch(Protocol):
    async def search(
        self, text: str, *, top_k: int = 8, source_kinds: Sequence[SourceKind] | None = None
    ) -> list[DocChunk]: ...


class Planner(Protocol):
    async def plan(
        self,
        question: str,
        *,
        queries: Sequence[QuerySpec],
        recipes: Sequence[RecipeSpec],
        history: Sequence[Turn] = (),
    ) -> list[PlanStep]: ...


class Answerer(Protocol):
    async def answer(
        self,
        question: str,
        evidence: Sequence[Evidence],
        *,
        history: Sequence[Turn] = (),
        as_of: datetime | None = None,
    ) -> Answer: ...


def label_evidence(
    queries: Sequence[QueryResult] = (),
    marts: Sequence[MartResult] = (),
    docs: Sequence[DocChunk] = (),
) -> list[Evidence]:
    """Label evidence in the fixed order D1…, M1…, S1…."""
    out: list[Evidence] = []
    out += [Evidence(f"D{i}", "query", query=q) for i, q in enumerate(queries, 1)]
    out += [Evidence(f"M{i}", "mart", mart=m) for i, m in enumerate(marts, 1)]
    out += [Evidence(f"S{i}", "doc", doc=d) for i, d in enumerate(docs, 1)]
    return out
