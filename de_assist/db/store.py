"""The analysis store: conversations, analyses and the evidence they cited (SPEC section 9).

Ported in spirit from policy-intel ``rag_chat/store.py`` (conversations and messages), on the
Postgres ``assist`` schema of migration 0005 instead of the lab's SQLite. It writes through
``ASSIST_DSN`` (the role that may write only ``assist.*`` and ``analytics.*``) and reads the
marts and recipe runs through the same role: the Inspector's read-only role need not see them.

What a saved analysis holds:

* ``assist.analysis``: question, plan, answer, checks, trace, the time it ran (``analysed_at``)
  and how current its evidence was (``data_as_of_min/max``, ``business_as_of_max``, from
  ``answer.trace.as_of_summary``), model, usage and cost, and ``rerun_of``;
* ``assist.analysis_source``: one row per evidence label. D and M rows keep columns, rows (at
  most ``store_rows``), params, ``AsOf`` and ``run_ids``; M rows also ``recipe_run_id``; S rows
  keep the document fields and the passage text;
* ``assist.message``: the question and the answer as two messages of the conversation.

Recipe runs and analyses: the runner stores ``recipe_run.analysis_id`` only when that analysis
already exists, and the workflow saves the analysis last. So the link that always holds is
``analysis_source.recipe_run_id``; in the same transaction as the analysis, the store also sets
``recipe_run.analysis_id`` on the runs this analysis computed itself (not on reused ones, which
belong to whoever ran them first).
"""

from __future__ import annotations

import json
import re
import uuid
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from typing import TYPE_CHECKING, Any

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from de_assist.analytics import marts
from de_assist.analytics.recipe import get as get_recipe
from de_assist.analytics.recipe import params_hash
from de_assist.analytics.recipe import registry as recipe_registry
from de_assist.analytics.runner import _reused as stored_mart_result
from de_assist.answer.trace import answer_dict, as_of_summary, jsonify, plan_dict
from de_assist.types import Answer, Evidence, MartResult, PlanStep, QueryResult, Turn
from de_core.inspect.db import page_bounds, paged
from de_core.inspect.errors import NotFound

if TYPE_CHECKING:
    from psycopg_pool import ConnectionPool

APPLICATION_NAME = "de_assist.store"
TITLE_CHARS = 120
HISTORY_TURNS = 20
DIFF_CAP = 200
"""Rows listed per added / removed / changed group of a compare (the counts stay exact)."""

#: Row key of each catalog query, for compare. A query not listed is keyed by its first column.
QUERY_KEYS: Mapping[str, tuple[str, ...]] = {
    "pipelines_status": ("pipeline_id",),
    "run_list": ("run_id",),
    "run_summary": ("pipeline_id", "status"),
    "failed_steps": ("run_id", "step_no", "entity"),
    "step_durations": ("run_id", "step_no", "entity"),
    "quarantine_by_rule": ("pipeline_id", "entity", "rule", "day"),
    "quarantine_sample": ("pipeline_id", "entity", "quarantine_id"),
    "freshness": ("pipeline_id", "entity"),
    "reconciliation": ("run_id", "entity", "layer"),
    "observation_breaches": ("run_id", "entity", "metric"),
    "account_month": ("month_start",),
    "complaint_month": ("product", "month_start"),
    "bank_quarter": ("quarter", "cert"),
    "dubai_mortgage_month": ("area_name", "month_start"),
    "match_metrics": ("run_id", "metric"),
}
#: Params that hold the window a query resolved, not what was asked: ignored when matching the
#: sources of two analyses (a re-run reads the window ending now, so they always differ).
WINDOW_PARAMS = frozenset({"since", "until"})

_SOURCE_COLUMNS = (
    "label",
    "kind",
    "name",
    "params",
    "columns",
    "rows",
    "row_count",
    "truncated",
    "analysed_at",
    "data_as_of",
    "business_as_of",
    "run_ids",
    "recipe_run_id",
    "doc_key",
    "doc_version",
    "section",
    "commit_sha",
    "text",
)
_ANALYSIS_COLUMNS = (
    "analysis_id",
    "conversation_id",
    "question",
    "standalone_question",
    "status",
    "answer",
    "plan",
    "checks",
    "requested_as_of",
    "analysed_at",
    "data_as_of_min",
    "data_as_of_max",
    "business_as_of_max",
    "model",
    "prompt_version",
    "config_hash",
    "latency_ms",
    "tokens_in",
    "tokens_out",
    "cost_usd",
    "rerun_of",
    "error",
)


def _iso(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return (value.astimezone(UTC) if value.tzinfo else value.replace(tzinfo=UTC)).isoformat()
    return str(value)


def _dt(value: Any) -> datetime | None:
    """A stored or JSON time as an aware datetime."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    parsed = datetime.fromisoformat(str(value))
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def _str_or_none(value: Any) -> str | None:
    return None if value is None else str(value)


def _parse_id(value: str, what: str = "analysis") -> str:
    try:
        return str(uuid.UUID(str(value)))
    except ValueError:
        raise NotFound(f"{what} {value!r} not found") from None


# --------------------------------------------------------------------------- records
@dataclass(frozen=True)
class SourceRecord:
    """One stored evidence item (a row of ``assist.analysis_source``)."""

    label: str
    kind: str
    name: str
    params: Mapping[str, Any]
    columns: tuple[str, ...] | None
    rows: list[list[Any]] | None
    row_count: int | None
    truncated: bool
    analysed_at: datetime
    data_as_of: datetime | None
    business_as_of: datetime | None
    run_ids: tuple[int, ...]
    recipe_run_id: int | None = None
    doc_key: str | None = None
    doc_version: str | None = None
    section: str | None = None
    commit_sha: str | None = None
    text: str | None = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "label": self.label,
            "kind": self.kind,
            "name": self.name,
            "params": jsonify(self.params),
            "columns": None if self.columns is None else list(self.columns),
            "rows": self.rows,
            "row_count": self.row_count,
            "truncated": self.truncated,
            "analysed_at": _iso(self.analysed_at),
            "data_as_of": _iso(self.data_as_of),
            "business_as_of": _iso(self.business_as_of),
            "run_ids": list(self.run_ids),
            "recipe_run_id": self.recipe_run_id,
            "doc_key": self.doc_key,
            "doc_version": self.doc_version,
            "section": self.section,
            "commit_sha": self.commit_sha,
            "text": self.text,
        }


@dataclass(frozen=True)
class AnalysisRecord:
    """One stored analysis with its sources (what ``/ask`` and ``/analyses/{id}`` return)."""

    analysis_id: str
    conversation_id: str | None
    question: str
    standalone_question: str | None
    status: str
    answer: Mapping[str, Any]
    plan: list[dict[str, Any]]
    checks: Mapping[str, Any]
    requested_as_of: datetime | None
    analysed_at: datetime
    data_as_of_min: datetime | None
    data_as_of_max: datetime | None
    business_as_of_max: datetime | None
    model: str | None
    prompt_version: str | None
    config_hash: str | None
    latency_ms: int | None
    tokens_in: int
    tokens_out: int
    cost_usd: float
    rerun_of: str | None
    error: str | None
    sources: tuple[SourceRecord, ...] = ()
    reruns: tuple[str, ...] = ()
    """Analyses that re-ran this one, oldest first."""
    trace: Mapping[str, Any] | None = None

    @property
    def run_ids(self) -> list[int]:
        return sorted({r for s in self.sources for r in s.run_ids})

    def plan_steps(self) -> list[PlanStep]:
        return [
            PlanStep(p["kind"], p["name"], dict(p.get("params") or {}), p.get("reason") or "")
            for p in self.plan
        ]

    def source(self, label: str) -> SourceRecord:
        for s in self.sources:
            if s.label == label:
                return s
        raise KeyError(label)

    def as_dict(self, *, include_trace: bool = True) -> dict[str, Any]:
        out: dict[str, Any] = {
            "analysis_id": self.analysis_id,
            "conversation_id": self.conversation_id,
            "question": self.question,
            "standalone_question": self.standalone_question,
            "status": self.status,
            "answer": jsonify(self.answer),
            "plan": jsonify(self.plan),
            "checks": jsonify(self.checks),
            "requested_as_of": _iso(self.requested_as_of),
            "analysed_at": _iso(self.analysed_at),
            "data_as_of_min": _iso(self.data_as_of_min),
            "data_as_of_max": _iso(self.data_as_of_max),
            "business_as_of_max": _iso(self.business_as_of_max),
            "model": self.model,
            "prompt_version": self.prompt_version,
            "config_hash": self.config_hash,
            "latency_ms": self.latency_ms,
            "tokens_in": self.tokens_in,
            "tokens_out": self.tokens_out,
            "cost_usd": self.cost_usd,
            "rerun_of": self.rerun_of,
            "reruns": list(self.reruns),
            "error": self.error,
            "run_ids": self.run_ids,
            "sources": [s.as_dict() for s in self.sources],
        }
        if include_trace:
            out["trace"] = jsonify(self.trace) if self.trace is not None else None
        return out


@dataclass
class AnalysisDraft:
    """Everything the workflow's ``save`` node hands to :meth:`AnalysisStore.save_analysis`."""

    question: str
    standalone_question: str | None
    answer: Answer
    plan: Sequence[PlanStep]
    evidence: Sequence[Evidence]
    analysed_at: datetime
    checks: Mapping[str, Any] = field(default_factory=dict)
    trace: Mapping[str, Any] = field(default_factory=dict)
    conversation_id: str | None = None
    start_conversation: bool = True
    """No ``conversation_id``: start one (an ask). A re-run is saved outside conversations."""
    requested_as_of: datetime | None = None
    config_hash: str | None = None
    latency_ms: int | None = None
    tokens_in: int = 0
    tokens_out: int = 0
    cost_usd: float = 0.0
    rerun_of: str | None = None
    error: str | None = None
    created_recipe_runs: Sequence[int] = ()
    store_rows: int = 500
    analysis_id: str = field(default_factory=lambda: str(uuid.uuid4()))


@dataclass(frozen=True)
class AnalysisFilters:
    """Filters of ``GET /analyses``. ``analysed_before`` is exclusive."""

    q: str | None = None
    status: str | None = None
    pipeline_id: str | None = None
    run_id: int | None = None
    analysed_from: datetime | None = None
    analysed_before: datetime | None = None


def _like(text: str) -> str:
    """``text`` as an ILIKE pattern matching it anywhere, its own wildcards escaped."""
    escaped = text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return f"%{escaped}%"


def _pipeline_mentions(pipeline_id: str) -> str:
    """A regex (Postgres ``~*``) for a question mentioning the pipeline: its id or its alias."""
    from de_assist.graph.planner import PIPELINE_ALIASES

    names = [pipeline_id] + [a for a, pid in PIPELINE_ALIASES.items() if pid == pipeline_id]
    return r"\m(" + "|".join(re.escape(n) for n in names) + r")\M"


# --------------------------------------------------------------------------- the store
class AnalysisStore:
    """Reads and writes the ``assist`` schema (and reads the ``analytics`` marts).

    Give a DSN (a connection per call) or a ``psycopg_pool.ConnectionPool`` made with
    ``kwargs={"autocommit": True}``. Every write runs in one transaction.
    """

    def __init__(self, dsn: str | None = None, *, pool: ConnectionPool[Any] | None = None) -> None:
        if dsn is None and pool is None:
            raise ValueError("AnalysisStore needs a dsn or a pool (ASSIST_DSN)")
        self._dsn = dsn
        self._pool = pool

    @contextmanager
    def _conn(self) -> Iterator[psycopg.Connection[Any]]:
        if self._pool is not None:
            with self._pool.connection() as conn:
                if not conn.autocommit:
                    conn.autocommit = True
                conn.execute("SET TIME ZONE 'UTC'")
                yield conn
            return
        assert self._dsn is not None
        with psycopg.connect(self._dsn, autocommit=True, application_name=APPLICATION_NAME) as conn:
            conn.execute("SET TIME ZONE 'UTC'")
            yield conn

    def ping(self) -> bool:
        """True when the store's database answers and the ``assist`` schema exists."""
        with self._conn() as conn:
            row = conn.execute("SELECT to_regclass('assist.analysis') IS NOT NULL").fetchone()
        return bool(row and row[0])

    # ----------------------------------------------------------------- conversations
    def history(self, conversation_id: str, *, turns: int = HISTORY_TURNS) -> list[Turn]:
        """The last ``turns`` messages of a conversation, oldest first; NotFound if unknown."""
        cid = _parse_id(conversation_id, "conversation")
        with self._conn() as conn:
            if (
                conn.execute(
                    "SELECT 1 FROM assist.conversation WHERE conversation_id = %s", (cid,)
                ).fetchone()
                is None
            ):
                raise NotFound(f"conversation {conversation_id!r} not found")
            rows = conn.execute(
                "SELECT role, text FROM (SELECT seq, role, text FROM assist.message"
                " WHERE conversation_id = %s ORDER BY seq DESC LIMIT %s) m ORDER BY seq",
                (cid, turns),
            ).fetchall()
        return [Turn(role=r[0], text=r[1]) for r in rows]

    def conversation(self, conversation_id: str) -> dict[str, Any]:
        cid = _parse_id(conversation_id, "conversation")
        with self._conn() as conn, conn.cursor(row_factory=dict_row) as cur:
            head = cur.execute(
                "SELECT conversation_id, title, created_at, updated_at FROM assist.conversation"
                " WHERE conversation_id = %s",
                (cid,),
            ).fetchone()
            if head is None:
                raise NotFound(f"conversation {conversation_id!r} not found")
            msgs = cur.execute(
                "SELECT seq, role, text, analysis_id, created_at FROM assist.message"
                " WHERE conversation_id = %s ORDER BY seq",
                (cid,),
            ).fetchall()
        return {
            "conversation_id": str(head["conversation_id"]),
            "title": head["title"],
            "created_at": _iso(head["created_at"]),
            "updated_at": _iso(head["updated_at"]),
            "messages": [
                {
                    "seq": m["seq"],
                    "role": m["role"],
                    "text": m["text"],
                    "analysis_id": None if m["analysis_id"] is None else str(m["analysis_id"]),
                    "created_at": _iso(m["created_at"]),
                }
                for m in msgs
            ],
        }

    # ----------------------------------------------------------------- write
    def save_analysis(self, draft: AnalysisDraft) -> str:
        """Insert the analysis, its sources and its two messages in one transaction."""
        summary = as_of_summary(draft.evidence)
        cid = draft.conversation_id
        with self._conn() as conn, conn.transaction():
            if cid is not None:
                cid = _parse_id(cid, "conversation")
                found = conn.execute(
                    "SELECT 1 FROM assist.conversation WHERE conversation_id = %s FOR UPDATE",
                    (cid,),
                ).fetchone()
                if found is None:
                    raise NotFound(f"conversation {draft.conversation_id!r} not found")
            elif draft.start_conversation:
                title = " ".join(draft.question.split())[:TITLE_CHARS]
                row = conn.execute(
                    "INSERT INTO assist.conversation (title, created_at, updated_at)"
                    " VALUES (%s, %s, %s) RETURNING conversation_id",
                    (title, draft.analysed_at, draft.analysed_at),
                ).fetchone()
                assert row is not None
                cid = str(row[0])
            conn.execute(
                "INSERT INTO assist.analysis (analysis_id, conversation_id, question,"
                " standalone_question, status, answer, plan, checks, trace, requested_as_of,"
                " analysed_at, data_as_of_min, data_as_of_max, business_as_of_max, model,"
                " prompt_version, config_hash, latency_ms, tokens_in, tokens_out, cost_usd,"
                " rerun_of, error) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,"
                " %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                (
                    draft.analysis_id,
                    cid,
                    draft.question,
                    draft.standalone_question,
                    draft.answer.status,
                    Jsonb(answer_dict(draft.answer)),
                    Jsonb(plan_dict(draft.plan)),
                    Jsonb(jsonify(draft.checks)),
                    Jsonb(jsonify(draft.trace)),
                    draft.requested_as_of,
                    draft.analysed_at,
                    _dt(summary["data_as_of_min"]),
                    _dt(summary["data_as_of_max"]),
                    _dt(summary["business_as_of_max"]),
                    draft.answer.model,
                    draft.answer.prompt_version,
                    draft.config_hash,
                    draft.latency_ms,
                    draft.tokens_in,
                    draft.tokens_out,
                    Decimal(str(round(draft.cost_usd, 6))),
                    draft.rerun_of,
                    draft.error,
                ),
            )
            with conn.cursor() as cur:
                cur.executemany(
                    "INSERT INTO assist.analysis_source (analysis_id, label, kind, name, params,"
                    " columns, rows, row_count, truncated, analysed_at, data_as_of,"
                    " business_as_of, run_ids, recipe_run_id, doc_key, doc_version, section,"
                    " commit_sha, text) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,"
                    " %s, %s, %s, %s, %s, %s, %s, %s)",
                    [_source_row(draft.analysis_id, ev, draft.store_rows) for ev in draft.evidence],
                )
            if draft.created_recipe_runs:
                conn.execute(
                    "UPDATE assist.recipe_run SET analysis_id = %s"
                    " WHERE recipe_run_id = ANY(%s) AND analysis_id IS NULL",
                    (draft.analysis_id, list(draft.created_recipe_runs)),
                )
            if cid is not None:
                row = conn.execute(
                    "SELECT coalesce(max(seq), 0) FROM assist.message WHERE conversation_id = %s",
                    (cid,),
                ).fetchone()
                seq = int(row[0]) if row else 0
                conn.execute(
                    "INSERT INTO assist.message (conversation_id, seq, role, text, analysis_id,"
                    " created_at) VALUES (%s, %s, 'user', %s, NULL, %s),"
                    " (%s, %s, 'assistant', %s, %s, %s)",
                    (
                        cid,
                        seq + 1,
                        draft.question,
                        draft.analysed_at,
                        cid,
                        seq + 2,
                        draft.answer.text,
                        draft.analysis_id,
                        draft.analysed_at,
                    ),
                )
                conn.execute(
                    "UPDATE assist.conversation SET updated_at = greatest(updated_at, %s)"
                    " WHERE conversation_id = %s",
                    (draft.analysed_at, cid),
                )
        return draft.analysis_id

    # ----------------------------------------------------------------- read
    def get(self, analysis_id: str, *, include_trace: bool = True) -> AnalysisRecord:
        """One analysis with its sources (labels in order D1…, M1…, S1…); NotFound if unknown."""
        aid = _parse_id(analysis_id)
        cols = ", ".join(_ANALYSIS_COLUMNS) + (", trace" if include_trace else "")
        with self._conn() as conn, conn.cursor(row_factory=dict_row) as cur:
            head = cur.execute(
                f"SELECT {cols} FROM assist.analysis WHERE analysis_id = %s",
                (aid,),
            ).fetchone()
            if head is None:
                raise NotFound(f"analysis {analysis_id!r} not found")
            sources = cur.execute(
                f"SELECT {', '.join(_SOURCE_COLUMNS)} FROM assist.analysis_source"
                " WHERE analysis_id = %s ORDER BY"
                " CASE left(label, 1) WHEN 'D' THEN 0 WHEN 'M' THEN 1 ELSE 2 END,"
                " substr(label, 2)::int",
                (aid,),
            ).fetchall()
            reruns = cur.execute(
                "SELECT analysis_id FROM assist.analysis WHERE rerun_of = %s"
                " ORDER BY analysed_at, analysis_id",
                (aid,),
            ).fetchall()
        return _record(head, sources, [str(r["analysis_id"]) for r in reruns])

    def list_analyses(
        self, filters: AnalysisFilters | None = None, *, page: int = 1, page_size: int = 50
    ) -> dict[str, Any]:
        """Analyses newest first, filtered; ``{items, total, page, page_size}``."""
        f = filters or AnalysisFilters()
        page, page_size = page_bounds(page, page_size)
        params: dict[str, Any] = {
            "q": f.q or None,
            "q_like": _like(f.q) if f.q else None,
            "status": f.status or None,
            "pipeline_id": f.pipeline_id or None,
            "p_rx": _pipeline_mentions(f.pipeline_id) if f.pipeline_id else None,
            "run_id": f.run_id,
            "from": f.analysed_from,
            "before": f.analysed_before,
        }
        where = """
            WHERE (%(q)s::text IS NULL OR a.question ILIKE %(q_like)s
                   OR a.standalone_question ILIKE %(q_like)s)
              AND (%(status)s::text IS NULL OR a.status = %(status)s)
              AND (%(pipeline_id)s::text IS NULL OR a.question ~* %(p_rx)s
                   OR a.standalone_question ~* %(p_rx)s
                   OR EXISTS (SELECT 1 FROM assist.analysis_source s
                              WHERE s.analysis_id = a.analysis_id
                                AND s.params ->> 'pipeline_id' = %(pipeline_id)s))
              AND (%(run_id)s::bigint IS NULL
                   OR EXISTS (SELECT 1 FROM assist.analysis_source s
                              WHERE s.analysis_id = a.analysis_id
                                AND s.run_ids @> ARRAY[%(run_id)s::bigint]))
              AND (%(from)s::timestamptz IS NULL OR a.analysed_at >= %(from)s)
              AND (%(before)s::timestamptz IS NULL OR a.analysed_at < %(before)s)"""
        with self._conn() as conn, conn.cursor(row_factory=dict_row) as cur:
            total_row = cur.execute(
                "SELECT count(*) AS n FROM assist.analysis a" + where, params
            ).fetchone()
            rows = cur.execute(
                "SELECT a.analysis_id, a.conversation_id, a.question, a.standalone_question,"
                " a.status, a.answer ->> 'text' AS answer_text, a.requested_as_of,"
                " a.analysed_at, a.data_as_of_min, a.data_as_of_max, a.business_as_of_max,"
                " a.model, a.latency_ms, a.cost_usd, a.rerun_of,"
                " (SELECT count(*) FROM assist.analysis_source s"
                "  WHERE s.analysis_id = a.analysis_id) AS source_count"
                " FROM assist.analysis a"
                + where
                + " ORDER BY a.analysed_at DESC, a.analysis_id LIMIT %(limit)s OFFSET %(offset)s",
                {**params, "limit": page_size, "offset": (page - 1) * page_size},
            ).fetchall()
        items = [
            {
                "analysis_id": str(r["analysis_id"]),
                "conversation_id": _str_or_none(r["conversation_id"]),
                "question": r["question"],
                "standalone_question": r["standalone_question"],
                "status": r["status"],
                "answer_text": r["answer_text"],
                "requested_as_of": _iso(r["requested_as_of"]),
                "analysed_at": _iso(r["analysed_at"]),
                "data_as_of_min": _iso(r["data_as_of_min"]),
                "data_as_of_max": _iso(r["data_as_of_max"]),
                "business_as_of_max": _iso(r["business_as_of_max"]),
                "model": r["model"],
                "latency_ms": r["latency_ms"],
                "cost_usd": float(r["cost_usd"]),
                "rerun_of": None if r["rerun_of"] is None else str(r["rerun_of"]),
                "source_count": int(r["source_count"]),
            }
            for r in rows
        ]
        return paged(items, int(total_row["n"]) if total_row else 0, page, page_size)

    def compare(self, a: str, b: str) -> dict[str, Any]:
        """Per-source diff of two analyses (usually one and its re-run): see
        :func:`compare_records`."""
        return compare_records(self.get(a, include_trace=False), self.get(b, include_trace=False))

    # ----------------------------------------------------------------- marts
    def latest_mart(
        self, recipe: str, params: Mapping[str, Any], *, row_cap: int = 500
    ) -> MartResult | None:
        """The newest succeeded run of ``recipe`` with these params (same params hash), read back
        from its mart as a reused :class:`MartResult`; None when there is none. What the workflow
        cites when recipe runs are not allowed."""
        r = get_recipe(recipe)
        h = params_hash(r.parse_params(params))
        with self._conn() as conn:
            run = marts.latest_run(conn, recipe, h)
            if run is None:
                return None
            return stored_mart_result(conn, r.spec, run, row_cap)

    def recipes(self) -> list[dict[str, Any]]:
        """The recipe catalog with each recipe's newest succeeded run (any params)."""
        out: list[dict[str, Any]] = []
        with self._conn() as conn:
            for r in recipe_registry().values():
                s = r.spec
                latest = marts.latest_run(conn, s.name)
                out.append(
                    {
                        "name": s.name,
                        "version": s.version,
                        "description": s.description,
                        "mart": s.mart,
                        "inputs": list(s.inputs),
                        "key": list(s.key),
                        "columns": list(s.columns),
                        "params_schema": jsonify(s.params_schema),
                        "schedule": s.schedule,
                        "latest_run": None if latest is None else run_dict(latest),
                    }
                )
        return out

    def recipe_runs(self, recipe: str, *, page: int = 1, page_size: int = 50) -> dict[str, Any]:
        """Runs of one recipe in every status, newest first."""
        get_recipe(recipe)
        page, page_size = page_bounds(page, page_size)
        with self._conn() as conn:
            total = conn.execute(
                "SELECT count(*) FROM assist.recipe_run WHERE recipe = %s", (recipe,)
            ).fetchone()
            runs = marts.recipe_runs(conn, recipe, limit=page_size, offset=(page - 1) * page_size)
        return paged([run_dict(r) for r in runs], int(total[0]) if total else 0, page, page_size)

    def mart_page(
        self,
        recipe: str,
        recipe_run_id: int | None = None,
        *,
        page: int = 1,
        page_size: int = 50,
    ) -> dict[str, Any]:
        """Rows of one run of a recipe (default: the newest succeeded run), with the run."""
        spec = get_recipe(recipe).spec
        page, page_size = page_bounds(page, page_size)
        with self._conn() as conn:
            run = None
            if recipe_run_id is not None:
                run = marts.get_run(conn, recipe_run_id)
                if run is None or run["recipe"] != recipe:
                    raise NotFound(f"recipe run {recipe_run_id} of {recipe!r} not found")
            p = marts.mart_rows(
                conn, recipe, recipe_run_id, limit=page_size, offset=(page - 1) * page_size
            )
            if run is None and p.recipe_run_id is not None:
                run = marts.get_run(conn, p.recipe_run_id)
        return {
            "recipe": recipe,
            "mart": spec.mart,
            "recipe_run_id": p.recipe_run_id,
            "run": None if run is None else run_dict(run),
            "columns": list(p.columns),
            "key": list(spec.key),
            "rows": [list(r) for r in p.rows],
            "total": p.total,
            "page": page,
            "page_size": page_size,
        }


# --------------------------------------------------------------------------- helpers
def run_dict(run: Mapping[str, Any]) -> dict[str, Any]:
    """An ``assist.recipe_run`` row as JSON."""
    out: dict[str, Any] = {}
    for k in marts.RUN_COLUMNS:
        v = run.get(k)
        if k in (
            "started_at",
            "ended_at",
            "analysed_at",
            "data_as_of",
            "business_as_of",
            "last_checked_at",
        ):
            out[k] = _iso(v)
        elif k == "run_ids":
            out[k] = [int(x) for x in v or ()]
        elif k == "reuse_count":
            out[k] = int(v or 0)
        elif k in ("analysis_id",):
            out[k] = None if v is None else str(v)
        elif k == "fingerprint" or k == "params_hash":
            out[k] = None if v is None else str(v).strip()
        else:
            out[k] = jsonify(v)
    return out


def _source_row(analysis_id: str, ev: Evidence, store_rows: int) -> tuple[Any, ...]:
    a = ev.as_of()
    assert a is not None
    res: QueryResult | MartResult | None = ev.query if ev.query is not None else ev.mart
    if res is not None:
        rows = jsonify(list(res.rows[:store_rows]))
        name = res.name if isinstance(res, QueryResult) else res.recipe
        return (
            analysis_id,
            ev.label,
            ev.kind,
            name,
            Jsonb(jsonify(res.params)),
            list(res.columns),
            Jsonb(rows),
            res.row_count,
            res.truncated or len(res.rows) > store_rows,
            a.analysed_at,
            a.data_as_of,
            a.business_as_of,
            list(a.run_ids),
            ev.mart.recipe_run_id if ev.mart is not None else None,
            None,
            None,
            None,
            None,
            None,
        )
    d = ev.doc
    assert d is not None
    return (
        analysis_id,
        ev.label,
        ev.kind,
        d.doc_key,
        Jsonb({"chunk_id": d.chunk_id, "source_kind": d.source_kind, "score": d.score}),
        None,
        None,
        None,
        False,
        d.indexed_at,
        None,
        None,
        [],
        None,
        d.doc_key,
        d.doc_version,
        d.section,
        d.commit_sha,
        d.text,
    )


def _record(
    head: Mapping[str, Any], sources: Sequence[Mapping[str, Any]], reruns: Sequence[str]
) -> AnalysisRecord:
    return AnalysisRecord(
        analysis_id=str(head["analysis_id"]),
        conversation_id=None if head["conversation_id"] is None else str(head["conversation_id"]),
        question=head["question"],
        standalone_question=head["standalone_question"],
        status=head["status"],
        answer=head["answer"] or {},
        plan=list(head["plan"] or []),
        checks=head["checks"] or {},
        requested_as_of=head["requested_as_of"],
        analysed_at=head["analysed_at"],
        data_as_of_min=head["data_as_of_min"],
        data_as_of_max=head["data_as_of_max"],
        business_as_of_max=head["business_as_of_max"],
        model=head["model"],
        prompt_version=head["prompt_version"],
        config_hash=None if head["config_hash"] is None else str(head["config_hash"]).strip(),
        latency_ms=head["latency_ms"],
        tokens_in=int(head["tokens_in"]),
        tokens_out=int(head["tokens_out"]),
        cost_usd=float(head["cost_usd"]),
        rerun_of=None if head["rerun_of"] is None else str(head["rerun_of"]),
        error=head["error"],
        sources=tuple(
            SourceRecord(
                label=s["label"],
                kind=s["kind"],
                name=s["name"],
                params=s["params"] or {},
                columns=None if s["columns"] is None else tuple(s["columns"]),
                rows=s["rows"],
                row_count=s["row_count"],
                truncated=bool(s["truncated"]),
                analysed_at=s["analysed_at"],
                data_as_of=s["data_as_of"],
                business_as_of=s["business_as_of"],
                run_ids=tuple(int(x) for x in s["run_ids"] or ()),
                recipe_run_id=s["recipe_run_id"],
                doc_key=s["doc_key"],
                doc_version=s["doc_version"],
                section=s["section"],
                commit_sha=s["commit_sha"],
                text=s["text"],
            )
            for s in sources
        ),
        reruns=tuple(reruns),
        trace=head.get("trace"),
    )


# --------------------------------------------------------------------------- compare
def source_key(s: SourceRecord) -> tuple[str, ...]:
    """Which source of one analysis matches which of another: kind, name and the params as
    planned (the resolved window left out). Documents match by document and section."""
    if s.kind == "doc":
        return (s.kind, s.doc_key or s.name, s.section or "")
    params = {k: v for k, v in s.params.items() if k not in WINDOW_PARAMS}
    return (s.kind, s.name, json.dumps(params, sort_keys=True, default=str))


def row_key_columns(s: SourceRecord) -> tuple[str, ...]:
    """Key of a D / M source's rows: the recipe key for marts, the declared key (else the first
    column) for queries; only columns the rows have."""
    cols = tuple(s.columns or ())
    if s.kind == "mart" and s.name in recipe_registry():
        key = recipe_registry()[s.name].spec.key
    else:
        key = QUERY_KEYS.get(s.name, cols[:1])
    kept = tuple(c for c in key if c in cols)
    return kept or cols[:1]


def _rows_by_key(
    s: SourceRecord, key: Sequence[str]
) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    """Rows as dicts by their key (as canonical JSON), and each key's values."""
    cols = list(s.columns or ())
    rows: dict[str, dict[str, Any]] = {}
    keys: dict[str, dict[str, Any]] = {}
    for raw in s.rows or []:
        row = dict(zip(cols, raw, strict=False))
        values = {c: row.get(c) for c in key}
        k = json.dumps([values[c] for c in key], default=str)
        rows[k] = row
        keys[k] = values
    return rows, keys


def diff_rows(old: SourceRecord, new: SourceRecord) -> dict[str, Any]:
    """Added, removed and changed rows between two stored row sets, by key; a changed row lists
    the cells that differ as ``{"old": ..., "new": ...}``. Only stored rows are compared, so a
    source cut at ``store_rows`` makes the diff partial (``partial`` says so)."""
    key = row_key_columns(new if new.columns else old)
    a_rows, _ = _rows_by_key(old, key)
    b_rows, b_keys = _rows_by_key(new, key)
    added = [b_rows[k] for k in b_rows if k not in a_rows]
    removed = [a_rows[k] for k in a_rows if k not in b_rows]
    changed: list[dict[str, Any]] = []
    unchanged = 0
    for k in a_rows.keys() & b_rows.keys():
        a, b = a_rows[k], b_rows[k]
        cells = {
            c: {"old": a.get(c), "new": b.get(c)}
            for c in dict.fromkeys([*a, *b])
            if c not in key and a.get(c) != b.get(c)
        }
        if cells:
            changed.append({"key": b_keys[k], "cells": cells})
        else:
            unchanged += 1
    changed.sort(key=lambda c: json.dumps(list(c["key"].values()), default=str))
    return {
        "key": list(key),
        "added": added[:DIFF_CAP],
        "removed": removed[:DIFF_CAP],
        "changed": changed[:DIFF_CAP],
        "counts": {
            "added": len(added),
            "removed": len(removed),
            "changed": len(changed),
            "unchanged": unchanged,
        },
        "partial": bool(old.truncated or new.truncated),
    }


def _stamp(a: Any, b: Any) -> dict[str, Any]:
    return {"a": _iso(a), "b": _iso(b), "changed": a != b}


def _side(r: AnalysisRecord) -> dict[str, Any]:
    return {
        "analysis_id": r.analysis_id,
        "question": r.question,
        "status": r.status,
        "analysed_at": _iso(r.analysed_at),
        "requested_as_of": _iso(r.requested_as_of),
        "data_as_of_min": _iso(r.data_as_of_min),
        "data_as_of_max": _iso(r.data_as_of_max),
        "business_as_of_max": _iso(r.business_as_of_max),
        "answer_text": r.answer.get("text"),
        "rerun_of": r.rerun_of,
    }


def compare_records(a: AnalysisRecord, b: AnalysisRecord) -> dict[str, Any]:
    """What changed between analysis ``a`` (then) and ``b`` (now), source by source.

    Sources pair up by :func:`source_key` (in label order when a key repeats). For each pair:
    ``data_as_of`` and ``business_as_of`` then vs now, the row counts and the row diff on the
    key columns; documents report whether the document version or the passage changed. A source
    only one side has is listed with ``match`` ``only_a`` / ``only_b``.
    """
    pending: dict[tuple[str, ...], list[SourceRecord]] = {}
    for s in b.sources:
        pending.setdefault(source_key(s), []).append(s)
    pairs: list[tuple[SourceRecord | None, SourceRecord | None]] = []
    for s in a.sources:
        bucket = pending.get(source_key(s))
        pairs.append((s, bucket.pop(0) if bucket else None))
    pairs += [(None, s) for bucket in pending.values() for s in bucket]

    out_sources: list[dict[str, Any]] = []
    totals = {"added": 0, "removed": 0, "changed": 0}
    changed_sources = 0
    for old, new in pairs:
        ref = new or old
        assert ref is not None
        entry: dict[str, Any] = {
            "kind": ref.kind,
            "name": ref.name,
            "params": jsonify({k: v for k, v in ref.params.items() if k not in WINDOW_PARAMS}),
            "label_a": old.label if old else None,
            "label_b": new.label if new else None,
            "match": "both" if old and new else ("only_a" if old else "only_b"),
        }
        if old is None or new is None:
            changed_sources += 1
            out_sources.append(entry)
            continue
        if ref.kind == "doc":
            entry["doc_version"] = {
                "a": old.doc_version,
                "b": new.doc_version,
                "changed": old.doc_version != new.doc_version,
            }
            entry["text_changed"] = old.text != new.text
            entry["changed"] = entry["doc_version"]["changed"] or entry["text_changed"]
        else:
            entry["data_as_of"] = _stamp(old.data_as_of, new.data_as_of)
            entry["business_as_of"] = _stamp(old.business_as_of, new.business_as_of)
            entry["analysed_at"] = _stamp(old.analysed_at, new.analysed_at)
            entry["row_count"] = {"a": old.row_count, "b": new.row_count}
            entry["recipe_run_id"] = {"a": old.recipe_run_id, "b": new.recipe_run_id}
            diff = diff_rows(old, new)
            entry["diff"] = diff
            for k in totals:
                totals[k] += diff["counts"][k]
            entry["changed"] = bool(
                entry["data_as_of"]["changed"]
                or diff["counts"]["added"]
                or diff["counts"]["removed"]
                or diff["counts"]["changed"]
            )
        changed_sources += int(entry["changed"])
        out_sources.append(entry)
    return {
        "a": _side(a),
        "b": _side(b),
        "answer_changed": a.answer.get("text") != b.answer.get("text"),
        "status_changed": a.status != b.status,
        "sources": out_sources,
        "summary": {
            "sources": len(out_sources),
            "sources_changed": changed_sources,
            "rows_added": totals["added"],
            "rows_removed": totals["removed"],
            "rows_changed": totals["changed"],
        },
    }


__all__ = [
    "QUERY_KEYS",
    "AnalysisDraft",
    "AnalysisFilters",
    "AnalysisRecord",
    "AnalysisStore",
    "SourceRecord",
    "compare_records",
    "diff_rows",
    "run_dict",
]
