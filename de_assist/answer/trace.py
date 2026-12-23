"""The trace of one answer (SPEC 7.5; policy-intel ``rag_core/trace.py``, "full" form).

One JSON document with everything behind an answer: the question and its standalone form, the
plan, every evidence item with its ``AsOf``, the retrieval stages (passed through as given), the
rendered prompt and its sha256, the raw model output, citation validation, figure checks, usage
and timings per node. The Analysis page (ASSIST-07) reads it as stored.

Pure functions: no clock, no I/O. The caller passes ``recorded_at``; datetimes are written as ISO
strings so ``json.loads(to_json(t)) == t``. Not brought from policy-intel: the dedup form, text
stripping, authority and fact lanes, masking of the question (no user PII is asked for here; data
PII is masked by the executor before rows reach the evidence).
"""

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Mapping, Sequence
from dataclasses import fields, is_dataclass
from datetime import date, datetime
from typing import Any

from de_assist.answer.conversation import Condensed
from de_assist.answer.engine import AnswerTrace
from de_assist.answer.prompts import prompt_sha256
from de_assist.types import Answer, AsOf, Evidence, PlanStep
from de_core.inspect.db import jsonable

TRACE_SCHEMA = 1


def jsonify(value: Any) -> Any:
    """Any trace value as plain JSON: dataclasses and mappings as objects, tuples as lists,
    datetimes as ISO strings, everything else through ``de_core.inspect.db.jsonable``."""
    if isinstance(value, float) and not math.isfinite(value):
        return None  # NaN / inf are not JSON
    if value is None or isinstance(value, bool | int | float | str):
        return value
    if isinstance(value, datetime | date):
        return value.isoformat()
    if is_dataclass(value) and not isinstance(value, type):
        return {f.name: jsonify(getattr(value, f.name)) for f in fields(value)}
    if isinstance(value, Mapping):
        return {str(k): jsonify(v) for k, v in value.items()}
    if isinstance(value, list | tuple | set | frozenset):
        return [jsonify(v) for v in value]
    return jsonable(value)


def as_of_dict(as_of: AsOf | None) -> dict[str, Any] | None:
    if as_of is None:
        return None
    return {
        "analysed_at": jsonify(as_of.analysed_at),
        "data_as_of": jsonify(as_of.data_as_of),
        "business_as_of": jsonify(as_of.business_as_of),
        "run_ids": list(as_of.run_ids),
    }


def evidence_dict(ev: Evidence, *, max_rows: int | None = None) -> dict[str, Any]:
    """One evidence item with its ``AsOf``; rows capped at ``max_rows`` (the store keeps 500)."""
    out: dict[str, Any] = {"label": ev.label, "kind": ev.kind, "as_of": as_of_dict(ev.as_of())}
    if ev.query is not None or ev.mart is not None:
        res = ev.query if ev.query is not None else ev.mart
        assert res is not None
        rows = res.rows if max_rows is None else res.rows[:max_rows]
        out.update(
            params=jsonify(res.params),
            columns=list(res.columns),
            rows=jsonify(rows),
            row_count=res.row_count,
            truncated=res.truncated,
            rows_kept=len(rows),
        )
    if ev.query is not None:
        q = ev.query
        out.update(name=q.name, sql_sha256=q.sql_sha256, missing_sources=list(q.missing_sources))
    elif ev.mart is not None:
        m = ev.mart
        out.update(
            name=m.recipe,
            version=m.version,
            recipe_run_id=m.recipe_run_id,
            reused=m.reused,
            mart=m.mart,
        )
    elif ev.doc is not None:
        d = ev.doc
        out.update(
            name=d.doc_key,
            chunk_id=d.chunk_id,
            doc_key=d.doc_key,
            doc_version=d.doc_version,
            source_kind=d.source_kind,
            section=d.section,
            text=d.text,
            score=d.score,
            indexed_at=jsonify(d.indexed_at),
            commit_sha=d.commit_sha,
        )
    return out


def as_of_summary(evidence: Sequence[Evidence]) -> dict[str, Any]:
    """The analysis-level time stamps (SPEC 9): oldest and newest ``data_as_of`` and the newest
    ``business_as_of`` of the D/M evidence, and every run id it comes from."""
    stamps = [ev.as_of() for ev in evidence if ev.kind in ("query", "mart")]
    data = [s.data_as_of for s in stamps if s is not None and s.data_as_of is not None]
    business = [s.business_as_of for s in stamps if s is not None and s.business_as_of is not None]
    run_ids = sorted({r for s in stamps if s is not None for r in s.run_ids})
    return {
        "data_as_of_min": jsonify(min(data)) if data else None,
        "data_as_of_max": jsonify(max(data)) if data else None,
        "business_as_of_max": jsonify(max(business)) if business else None,
        "run_ids": run_ids,
    }


def plan_dict(steps: Sequence[PlanStep]) -> list[dict[str, Any]]:
    return [
        {"kind": s.kind, "name": s.name, "params": jsonify(s.params), "reason": s.reason}
        for s in steps
    ]


def answer_dict(answer: Answer) -> dict[str, Any]:
    return {
        "status": answer.status,
        "text": answer.text,
        "claims": [
            {"text": c.text, "sources": list(c.sources), "issues": list(c.issues)}
            for c in answer.claims
        ],
        "used_labels": list(answer.used_labels),
        "model": answer.model,
        "prompt_version": answer.prompt_version,
    }


def _clean(d: Mapping[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in d.items() if v is not None}


def build_trace(
    *,
    question: str,
    standalone_question: str | None = None,
    condensed: Condensed | Mapping[str, Any] | None = None,
    plan: Sequence[PlanStep] = (),
    plan_problems: Sequence[str] = (),
    evidence: Sequence[Evidence] = (),
    retrieval: Mapping[str, Any] | None = None,
    generation: AnswerTrace | Mapping[str, Any] | None = None,
    answer: Answer | None = None,
    timings_ms: Mapping[str, float] | None = None,
    recorded_at: datetime | None = None,
    requested_as_of: datetime | None = None,
    kind: str = "ask",
    max_rows: int | None = 500,
) -> dict[str, Any]:
    """The full trace of one answer. Every block is optional: a block that was not recorded is
    absent (never empty), so a reader can tell "not recorded" from "nothing happened"."""
    gen: Mapping[str, Any] | None = (
        generation.as_dict() if isinstance(generation, AnswerTrace) else generation
    )
    cond = condensed.as_dict() if isinstance(condensed, Condensed) else condensed
    standalone = standalone_question or (cond or {}).get("question")
    trace: dict[str, Any] = {
        "trace_schema": TRACE_SCHEMA,
        "kind": kind,
        "recorded_at": jsonify(recorded_at),
        "query": _clean(
            {
                "question": question,
                "standalone_question": standalone,
                "requested_as_of": jsonify(requested_as_of),
                "condense": jsonify(cond) if cond is not None else None,
            }
        ),
        "plan": {"steps": plan_dict(plan), "problems": list(plan_problems)},
        "evidence": [evidence_dict(ev, max_rows=max_rows) for ev in evidence],
        "as_of": as_of_summary(evidence),
    }
    if retrieval is not None:
        trace["retrieval"] = jsonify(retrieval)
    if gen is not None:
        trace["contract"] = _clean(
            {
                "prompt_version": gen.get("prompt_version"),
                "system": gen.get("system"),
                "user": gen.get("user"),
                "prompt_sha256": gen.get("prompt_sha256"),
                "raw_outputs": list(gen.get("raw_outputs") or []),
                "attempts": gen.get("attempts"),
                "json_mode": gen.get("json_mode"),
                "skipped": gen.get("skipped"),
                "error": gen.get("error"),
            }
        )
        trace["verification"] = {
            "citations": jsonify(gen.get("validation")),
            "figures": jsonify(gen.get("figures") or []),
        }
        trace["usage"] = jsonify(gen.get("usage") or {})
    if answer is not None:
        trace["answer"] = answer_dict(answer)
        usage = dict(trace.get("usage") or {})
        usage.update(
            tokens_in=answer.tokens_in,
            tokens_out=answer.tokens_out,
            cost_usd=answer.cost_usd,
            latency_ms=answer.latency_ms,
        )
        trace["usage"] = usage
    if timings_ms is not None:
        trace["timings_ms"] = {str(k): float(v) for k, v in timings_ms.items()}
    return _clean(trace)


def to_json(trace: Mapping[str, Any]) -> str:
    """The stored form: stable key order, so two equal traces are equal strings."""
    return json.dumps(trace, sort_keys=True, ensure_ascii=False, allow_nan=False)


def from_json(text: str) -> dict[str, Any]:
    data = json.loads(text)
    if not isinstance(data, dict):
        raise ValueError("a trace is a JSON object")
    return data


def trace_sha256(trace: Mapping[str, Any]) -> str:
    return hashlib.sha256(to_json(trace).encode()).hexdigest()


def prompt_check(trace: Mapping[str, Any]) -> str:
    """``match`` when the stored prompt hashes to the stored sha256, ``mismatch`` when not,
    ``not recorded`` without a prompt (no LLM call, or an old trace)."""
    contract = trace.get("contract") or {}
    sent, system, user = (
        contract.get("prompt_sha256"),
        contract.get("system"),
        contract.get("user"),
    )
    if not sent or system is None or user is None:
        return "not recorded"
    return "match" if prompt_sha256(system, user) == sent else "mismatch"
