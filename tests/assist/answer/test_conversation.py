"""Follow-up rewriting and the conversation block."""

from __future__ import annotations

from de_assist.answer.conversation import (
    clean_answer,
    condense,
    conversation_block,
    parse_condensed,
    window,
)
from de_assist.types import Turn

from .conftest import ScriptedLLM

HISTORY = [
    Turn("user", "How reliable was P1 this week?"),
    Turn("assistant", "P1 succeeded 91.67% of runs [M1]."),
]


async def test_condense_is_skipped_without_history() -> None:
    llm = ScriptedLLM(replies=[{"question": "should not be used"}])
    c = await condense(llm, [], "  How reliable was P1?  ")
    assert (c.question, c.skipped, c.rewritten) == ("How reliable was P1?", True, False)
    assert llm.calls == 0
    assert (await condense(None, HISTORY, "and P2?")).skipped


async def test_condense_uses_the_history() -> None:
    llm = ScriptedLLM(replies=['```json\n{"question": "How reliable was P2 this week?"}\n```'])
    c = await condense(llm, HISTORY, "and P2?")
    assert c.question == "How reliable was P2 this week?"
    assert c.rewritten and not c.skipped and c.error is None
    assert c.prompt_version == "condense.v1"
    assert c.usage.tokens_in == 120
    assert "<latest_message>and P2?</latest_message>" in llm.prompts[0]
    assert "[M1]" not in llm.prompts[0]  # earlier labels are stripped from history


async def test_condense_falls_back_on_a_bad_reply() -> None:
    llm = ScriptedLLM(replies=["P2 was 80% reliable."])
    c = await condense(llm, HISTORY, "and P2?")
    assert c.question == "and P2?" and not c.rewritten
    assert c.error is not None and "ValueError" in c.error
    llm = ScriptedLLM(replies=[TimeoutError("slow")])
    c = await condense(llm, HISTORY, "and P2?")
    assert c.question == "and P2?" and c.error is not None and "TimeoutError" in c.error


async def test_condense_records_added_terms() -> None:
    llm = ScriptedLLM(replies=[{"question": "How reliable was P2 compared with mortgages?"}])
    c = await condense(llm, HISTORY, "and P2?")
    assert "mortgages" in c.added
    assert c.as_dict()["usage"]["tokens_in"] == 120


def test_parse_condensed_rejects_long_or_empty() -> None:
    import pytest

    with pytest.raises(ValueError):
        parse_condensed('{"question": ""}')
    with pytest.raises(ValueError):
        parse_condensed('{"question": "' + "x" * 600 + '"}')


def test_conversation_block_and_window() -> None:
    assert conversation_block([]) == ""
    block = conversation_block(HISTORY)
    assert block.startswith("<conversation note=") and block.endswith("</conversation>\n\n")
    assert '<turn role="user">How reliable was P1 this week?</turn>' in block
    assert '<turn role="assistant">P1 succeeded 91.67% of runs.</turn>' in block
    turns = [Turn("user", str(i)) for i in range(10)]
    assert [t.text for t in window(turns, 2)] == ["6", "7", "8", "9"]
    assert window(turns, 0) == []


def test_clean_answer_cuts_at_a_sentence() -> None:
    text = "First sentence here. " * 30
    out = clean_answer(text, 100)
    assert out.endswith(". ...") and len(out) <= 110
