"""Answer parsing and citation validation (SPEC 7.3)."""

from __future__ import annotations

import pytest

from de_assist.answer.citations import (
    AnswerFormatError,
    label_key,
    parse_answer,
    validate,
)
from de_assist.answer.prompts import NO_ANSWER_MESSAGE

LABELS = ["D1", "D2", "M1", "S1"]


def test_parse_accepts_fenced_and_chatty_json() -> None:
    body = '{"status": "answered", "answer": "Yes [D1].", "claims": []}'
    for raw in (body, f"```json\n{body}\n```", f"Sure! Here it is:\n{body}\nHope it helps."):
        assert parse_answer(raw).answer == "Yes [D1]."
    with pytest.raises(AnswerFormatError):
        parse_answer("I cannot answer that.")
    with pytest.raises(AnswerFormatError):
        parse_answer('{"status": "answered"}')
    with pytest.raises(AnswerFormatError):
        parse_answer("[1, 2]")


def test_garbled_status_is_inferred_from_citations() -> None:
    p = parse_answer('{"status": " ", "answer": "P1 ran [D1]."}')
    assert (p.status, p.status_inferred) == ("answered", True)
    p = parse_answer('{"status": "dunno", "answer": "no idea"}')
    assert p.status == "no_answer"


def test_unknown_label_is_removed() -> None:
    parsed = parse_answer(
        '{"status": "answered", "answer": "P1 ran 3 runs [D1][D7] [S9, M1].",'
        ' "claims": [{"text": "P1 ran 3 runs", "sources": ["D1", "D7"]}]}'
    )
    v = validate(parsed, LABELS)
    assert v.status == "answered"
    assert v.text == "P1 ran 3 runs [D1] [M1]."
    assert v.claims[0].sources == ("D1",)
    assert v.removed_labels == ("D7", "S9")
    assert v.used_labels == ("D1", "M1")


def test_claim_without_valid_source_is_dropped() -> None:
    parsed = parse_answer(
        '{"status": "partial", "answer": "x",'
        ' "claims": [{"text": "kept [S1]", "sources": []},'
        ' {"text": "invented", "sources": ["D9"]}, {"text": "bare", "sources": []}]}'
    )
    v = validate(parsed, LABELS)
    assert v.status == "partial"
    assert [c.text for c in v.claims] == ["kept"]
    assert v.claims[0].sources == ("S1",)
    assert v.dropped_claims == ("invented", "bare")


def test_everything_invalid_becomes_no_answer_in_strict_mode() -> None:
    parsed = parse_answer(
        '{"status": "answered", "answer": "P1 is fine [D9].",'
        ' "claims": [{"text": "P1 is fine", "sources": ["D9"]}]}'
    )
    v = validate(parsed, LABELS, strict=True)
    assert (v.status, v.text, v.downgraded) == ("no_answer", NO_ANSWER_MESSAGE, True)
    assert v.claims == () and v.used_labels == ()
    assert v.removed_labels == ("D9",)
    lenient = validate(parsed, LABELS, strict=False)
    assert lenient.status == "answered" and lenient.claims == ()
    assert lenient.text == "P1 is fine."


def test_model_no_answer_gets_the_fixed_message() -> None:
    v = validate(parse_answer('{"status": "no_answer", "answer": "Maybe 42?"}'), LABELS)
    assert (v.status, v.text, v.downgraded) == ("no_answer", NO_ANSWER_MESSAGE, False)


def test_claims_read_from_the_answer_when_the_model_sent_none() -> None:
    parsed = parse_answer(
        '{"status": "answered", "answer": "P1 ran 3 times [D1]. It retries 3 times [S1]. '
        'Nothing else."}'
    )
    v = validate(parsed, LABELS)
    assert v.claims_from_text
    assert [(c.text, c.sources) for c in v.claims] == [
        ("P1 ran 3 times.", ("D1",)),
        ("It retries 3 times.", ("S1",)),
    ]


def test_label_order_is_d_m_s_then_number() -> None:
    assert sorted(["S1", "M2", "D10", "D2"], key=label_key) == ["D2", "D10", "M2", "S1"]
