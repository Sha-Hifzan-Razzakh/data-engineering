"""compare_records: sources paired by kind, name and planned params; rows diffed on their key."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from de_assist.db.store import AnalysisRecord, SourceRecord, compare_records, row_key_columns

T1 = datetime(2026, 12, 18, 6, tzinfo=UTC)
T2 = datetime(2026, 12, 22, 6, tzinfo=UTC)
RUN_COLS = ("run_id", "pipeline_id", "status", "duration_s")
MART_COLS = ("pipeline_id", "day", "runs", "success_rate")


def src(label: str, kind: str, name: str, **kw: Any) -> SourceRecord:
    base: dict[str, Any] = {
        "params": {},
        "columns": None,
        "rows": None,
        "row_count": None,
        "truncated": False,
        "analysed_at": T1,
        "data_as_of": None,
        "business_as_of": None,
        "run_ids": (),
    }
    base.update(kw)
    return SourceRecord(label=label, kind=kind, name=name, **base)


def record(aid: str, sources: tuple[SourceRecord, ...], text: str = "x") -> AnalysisRecord:
    return AnalysisRecord(
        analysis_id=aid,
        conversation_id=None,
        question="q",
        standalone_question="q",
        status="answered",
        answer={"text": text},
        plan=[],
        checks={},
        requested_as_of=None,
        analysed_at=T1,
        data_as_of_min=None,
        data_as_of_max=None,
        business_as_of_max=None,
        model=None,
        prompt_version=None,
        config_hash=None,
        latency_ms=1,
        tokens_in=0,
        tokens_out=0,
        cost_usd=0.0,
        rerun_of=None,
        error=None,
        sources=sources,
    )


def test_compare_reports_data_as_of_and_row_changes() -> None:
    then = record(
        "a",
        (
            src(
                "D1",
                "query",
                "run_list",
                params={"days": 7, "since": "2026-12-11", "until": "2026-12-18"},
                columns=RUN_COLS,
                rows=[[1, "P1", "succeeded", 10.0], [2, "P1", "running", None]],
                row_count=2,
                data_as_of=T1,
            ),
            src(
                "M1",
                "mart",
                "run_reliability_daily",
                params={"days": 7},
                columns=MART_COLS,
                rows=[["P1", "2026-12-17", 1, 100.0]],
                row_count=1,
                data_as_of=T1,
                recipe_run_id=4,
            ),
            src(
                "S1",
                "doc",
                "docs/x.md",
                doc_key="docs/x.md",
                section="A",
                doc_version="v1",
                text="t",
            ),
            src("S2", "doc", "docs/old.md", doc_key="docs/old.md", section=None, text="gone"),
        ),
        text="then",
    )
    now = record(
        "b",
        (
            src(
                "D1",
                "query",
                "run_list",
                params={"days": 7, "since": "2026-12-15", "until": "2026-12-22"},
                columns=RUN_COLS,
                rows=[[2, "P1", "failed", 3.5], [3, "P1", "succeeded", 9.0]],
                row_count=2,
                data_as_of=T2,
                truncated=True,
            ),
            src(
                "M1",
                "mart",
                "run_reliability_daily",
                params={"days": 7},
                columns=MART_COLS,
                rows=[["P1", "2026-12-17", 1, 100.0], ["P1", "2026-12-21", 2, 50.0]],
                row_count=2,
                data_as_of=T2,
                recipe_run_id=9,
            ),
            src(
                "S1",
                "doc",
                "docs/x.md",
                doc_key="docs/x.md",
                section="A",
                doc_version="v2",
                text="t",
            ),
        ),
        text="now",
    )
    out = compare_records(then, now)
    assert out["answer_changed"] is True and out["status_changed"] is False
    assert out["a"]["analysis_id"] == "a" and out["b"]["answer_text"] == "now"
    d1, m1, s1, s2 = out["sources"]

    assert (d1["label_a"], d1["label_b"], d1["match"]) == ("D1", "D1", "both")
    assert d1["params"] == {"days": 7}  # the resolved window is not part of the match
    assert d1["data_as_of"] == {"a": T1.isoformat(), "b": T2.isoformat(), "changed": True}
    diff = d1["diff"]
    assert diff["key"] == ["run_id"]
    assert diff["added"] == [
        {"run_id": 3, "pipeline_id": "P1", "status": "succeeded", "duration_s": 9.0}
    ]
    assert diff["removed"] == [
        {"run_id": 1, "pipeline_id": "P1", "status": "succeeded", "duration_s": 10.0}
    ]
    assert diff["changed"] == [
        {
            "key": {"run_id": 2},
            "cells": {
                "status": {"old": "running", "new": "failed"},
                "duration_s": {"old": None, "new": 3.5},
            },
        }
    ]
    assert diff["counts"] == {"added": 1, "removed": 1, "changed": 1, "unchanged": 0}
    assert diff["partial"] is True and d1["changed"] is True

    assert m1["diff"]["key"] == ["pipeline_id", "day"]
    assert m1["diff"]["counts"] == {"added": 1, "removed": 0, "changed": 0, "unchanged": 1}
    assert m1["recipe_run_id"] == {"a": 4, "b": 9}

    assert s1["doc_version"] == {"a": "v1", "b": "v2", "changed": True}
    assert s1["text_changed"] is False and s1["changed"] is True
    assert (s2["match"], s2["label_a"], s2["label_b"]) == ("only_a", "S2", None)

    assert out["summary"] == {
        "sources": 4,
        "sources_changed": 4,
        "rows_added": 2,
        "rows_removed": 1,
        "rows_changed": 1,
    }


def test_identical_analyses_have_no_changes() -> None:
    s = src(
        "D1",
        "query",
        "freshness",
        columns=("pipeline_id", "entity", "lag"),
        rows=[["P1", "account", 1]],
        row_count=1,
        data_as_of=T1,
    )
    out = compare_records(record("a", (s,)), record("b", (s,)))
    assert out["summary"]["sources_changed"] == 0
    assert out["sources"][0]["diff"]["key"] == ["pipeline_id", "entity"]
    assert out["sources"][0]["changed"] is False


def test_row_key_falls_back_to_the_first_column() -> None:
    s = src("D1", "query", "custom_query", columns=("a", "b"), rows=[])
    assert row_key_columns(s) == ("a",)
    assert row_key_columns(src("D1", "query", "run_list", columns=("x",))) == ("x",)


def test_only_b_sources_are_listed() -> None:
    s = src("D1", "query", "run_list", columns=RUN_COLS, rows=[], row_count=0)
    out = compare_records(record("a", ()), record("b", (s,)))
    assert [(x["match"], x["label_b"]) for x in out["sources"]] == [("only_b", "D1")]
