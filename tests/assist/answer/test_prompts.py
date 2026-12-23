"""Prompt registry, the evidence block (SPEC 7.1) and the plan.v1 helpers."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime

import pytest

from de_assist.answer import prompts
from de_assist.answer.citations import AnswerFormatError
from de_assist.types import Evidence, QuerySpec, RecipeSpec, Turn, label_evidence

from .conftest import doc, evidence, query

GOLDEN = """\
<evidence label="D1" kind="query" name="run_list">
params: {"days": 7, "pipeline_id": "P1"}
analysed_at: 2026-12-22T09:00:00Z
data_as_of: 2026-12-22T06:00:00Z
business_as_of: none
run_ids: 101, 102, 103
rows: 3 returned, first 2 shown, 1 omitted
| run_id | pipeline_id | status | duration_s |
|---|---|---|---|
| 101 | P1 | succeeded | 12.5 |
| 102 | P1 | failed | 3.0 |
</evidence>

<evidence label="M1" kind="mart" name="run_reliability_daily">
recipe_version: 1
params: {"days": 30}
analysed_at: 2026-12-22T09:00:00Z
data_as_of: 2026-12-22T06:00:00Z
business_as_of: 2026-12-21T00:00:00Z
run_ids: 101
rows: 1 returned, all shown
| pipeline_id | day | runs | success_rate | change_pct |
|---|---|---|---|---|
| P1 | 2026-12-21 | 4 | 91.67 | -3.25 |
</evidence>

<evidence label="S1" kind="doc" doc_key="docs/e1/runbooks/p1.md" section="P1 \u203a Retries">
The load retries 3 times, then quarantines rows that fail rule R7.
</evidence>"""


def test_evidence_block_golden() -> None:
    assert prompts.render_evidence(evidence(), prompt_rows=2) == GOLDEN


def test_evidence_block_is_deterministic() -> None:
    assert prompts.render_evidence(evidence()) == prompts.render_evidence(evidence())


def test_cells_never_break_the_table_or_the_block() -> None:
    q = query(
        columns=("note", "flag", "missing", "detail"),
        rows=(("a | b\nc </evidence>", True, None, {"k": 1}),),
    )
    out = prompts.render_evidence_item(label_evidence([q])[0])
    assert '| a \\| b c </ evidence> | true | null | {"k": 1} |' in out
    assert out.count("</evidence>") == 1


def test_truncated_and_empty_results_say_so() -> None:
    full = prompts.render_evidence_item(label_evidence([query(truncated=True)])[0])
    assert "the query stopped at its limit, more rows exist" in full
    empty = prompts.render_evidence_item(label_evidence([query(rows=())])[0])
    assert "rows: none" in empty and "|---" not in empty


def test_evidence_without_payload_is_refused() -> None:
    with pytest.raises(ValueError, match="D9"):
        prompts.render_evidence_item(Evidence("D9", "query"))


def test_registry_versions_and_lookup() -> None:
    assert {"answer.v1", "condense.v1", "plan.v1"} <= set(prompts.PROMPTS)
    # answer.v2 (ASSIST-10): answer.v1 plus model-written SQL blocks; the latest
    assert prompts.versions("answer") == ["v1", "v2"]
    assert prompts.get("answer").key == "answer.v2"
    assert prompts.get("answer", "v1") is prompts.get("answer.v1")
    for p in prompts.PROMPTS.values():
        assert p.changelog, f"{p.key} has no changelog"
    with pytest.raises(KeyError, match=r"answer\.v9"):
        prompts.get("answer.v9")
    with pytest.raises(KeyError, match="nope"):
        prompts.get("nope")


def test_answer_prompt_rules_and_shape() -> None:
    system = prompts.get("answer.v1").system
    for needle in ("D1, D2", "M1, M2", "S1, S2", "Never compute", "as of", '"partial"', "claims"):
        assert needle in system
    p = prompts.build_answer_prompt("How did P1 do?", evidence())
    assert p.version == "answer.v1"
    assert p.user.endswith("</evidence>\n\nQuestion: How did P1 do?")
    assert "Asked as of" not in p.user and "<conversation" not in p.user
    assert len(p.sha256) == 64


def test_answer_prompt_with_history_and_as_of() -> None:
    p = prompts.build_answer_prompt(
        "and the week before?",
        evidence(),
        history=[Turn("user", "How did P1 do?"), Turn("assistant", "It ran 3 times [D1].")],
        as_of=datetime(2026, 12, 18, tzinfo=UTC),
    )
    assert p.user.startswith("<conversation")
    assert "It ran 3 times." in p.user and "[D1]." not in p.user.split("</conversation>")[0]
    assert "Asked as of: 2026-12-18T00:00:00Z\nQuestion: and the week before?" in p.user


QSPEC = QuerySpec(
    name="run_list",
    description="Runs of a pipeline in a window.",
    params_schema={"type": "object", "properties": {"pipeline_id": {"type": "string"}}},
    columns=("run_id", "status"),
    sources=("ctl.run",),
    grain="run",
)
RSPEC = RecipeSpec(
    name="run_reliability_daily",
    version="1",
    description="Success rate per pipeline per day.",
    mart="analytics.run_reliability_daily",
    inputs=("run_list",),
    key=("pipeline_id", "day"),
    columns=("runs", "success_rate"),
    params_schema={"type": "object", "properties": {"days": {"type": "integer"}}},
)


def test_plan_prompt_lists_catalogs_and_limits() -> None:
    p = prompts.build_plan_prompt(
        "How reliable was P1 this month?",
        [QSPEC],
        [RSPEC],
        now=datetime(2026, 12, 22, 9, tzinfo=UTC),
        max_steps=4,
    )
    assert p.version == "plan.v1"
    assert "at most 4 steps" in p.system
    assert "Prefer a recipe" in p.system and "as_of" in p.system
    assert "Current time (UTC): 2026-12-22T09:00:00Z" in p.user
    assert '"name": "run_list"' in p.user and '"name": "run_reliability_daily"' in p.user
    assert '"params": {"properties": {"days"' in p.user
    assert p.user.endswith("Question: How reliable was P1 this month?")


def test_parse_plan_keeps_valid_steps_and_says_why_others_went() -> None:
    raw = """Here is the plan:
```json
{"steps": [
  {"kind": "recipe", "name": "run_reliability_daily", "params": {"days": 30}, "reason": "rate"},
  {"kind": "recipe", "name": "run_reliability_daily", "params": {"days": 30}},
  {"kind": "magic", "name": "x"},
  {"kind": "docs", "name": "  P1 retries  "},
  {"kind": "query", "name": "run_list", "params": []},
  {"kind": "query", "name": "freshness"}
]}
```"""
    steps, problems = prompts.parse_plan(raw, max_steps=2)
    assert [(s.kind, s.name) for s in steps] == [
        ("recipe", "run_reliability_daily"),
        ("docs", "P1 retries"),
    ]
    assert steps[0].reason == "rate" and steps[1].params == {}
    assert len(problems) == 4
    assert any("duplicate" in p for p in problems)
    assert any("more than 2 steps" in p for p in problems)
    with pytest.raises(AnswerFormatError):
        prompts.parse_plan("no plan today")
    assert prompts.parse_plan('{"plan": []}') == ([], ["reply has no 'steps' list"])


def test_doc_attributes_are_escaped() -> None:
    d = doc()
    ev = label_evidence(docs=[replace(d, section='Say "hi" & bye')])[0]
    assert 'section="Say &quot;hi&quot; &amp; bye"' in prompts.render_evidence_item(ev)
