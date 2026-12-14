"""Fingerprints and drift comparison (no database)."""

from __future__ import annotations

from de_core.extract.schema import compare, fingerprint, json_type


def test_json_types() -> None:
    assert [json_type(v) for v in ("a", 1, 1.5, True, None, {}, [])] == [
        "string",
        "number",
        "number",
        "boolean",
        "null",
        "object",
        "array",
    ]


def test_fingerprint_walks_nested_objects_and_arrays_and_prefers_non_null() -> None:
    fp = fingerprint(
        [
            {"id": 1, "tags": None, "company": {"name": "A"}},
            {"id": 2, "tags": ["x"], "events": [{"price": "1.0"}]},
        ]
    )
    assert fp == {
        "id": "number",
        "tags": "array",
        "company": "object",
        "company.name": "string",
        "events": "array",
        "events[].price": "string",
    }


def test_compare_baseline_new_missing_retyped() -> None:
    assert compare({}, {"a": "string"}, 1).baseline
    stored = {"a": ("string", "expected"), "b": ("number", "expected"), "c": ("string", "missing")}
    report = compare(stored, {"a": "number", "d": "string"}, records=3)
    assert report.new == ["d"]
    assert report.missing == ["b"]  # c was already missing
    assert report.retyped == {"a": ("string", "number")}
    assert report.drifted


def test_empty_run_reports_nothing_missing() -> None:
    report = compare({"a": ("string", "expected")}, {}, records=0)
    assert report.missing == []
    assert not report.drifted
