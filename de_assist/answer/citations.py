"""Answer parsing and citation validation (policy-intel ``generation/citations.py``; SPEC 7.3).

Every label an answer keeps must name evidence that was given to the model: invented labels are
removed, a claim left without a valid source is dropped, and (strict mode) an answer left with no
valid claim becomes ``no_answer``. The sources a reader sees are built from the evidence by
label, never from model text.

Kept from policy-intel: tolerant JSON parsing (fences, prose around the object), status
inference when the model garbles it, labels read from both ``sources`` and ``[X1]`` markers.
Dropped: quotes, conflicts, authority, contact stripping, referral text.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

from de_assist.answer.prompts import NO_ANSWER_MESSAGE
from de_assist.types import AnswerStatus, Claim

LABEL = re.compile(r"(?<![A-Za-z0-9])[DMS]\d+(?![A-Za-z0-9])")
MARKER = re.compile(r"\[\s*([DMS]\d+(?:\s*[,;]\s*[DMS]\d+)*)\s*\]")
"""``[D1]``, also ``[D1, M2]`` as models sometimes write them."""
_FENCE = re.compile(r"^```(?:json)?\s*|\s*```$", re.I)
_SENTENCE = re.compile(r"(?<=[.!?])\s+(?=[A-Z0-9\"'(\[])|\n+")
_MODEL_STATUSES = ("answered", "partial", "no_answer")
_ORDER = {"D": 0, "M": 1, "S": 2}


class AnswerFormatError(ValueError):
    """The model did not return the expected JSON object."""


def parse_json_object(raw: str) -> dict[str, Any]:
    """Strict JSON first; then tolerate code fences and prose around one object."""
    text = _FENCE.sub("", (raw or "").strip())
    try:
        data = json.loads(text)
    except ValueError:
        start, end = text.find("{"), text.rfind("}")
        if start == -1 or end <= start:
            raise AnswerFormatError("no JSON object in model output") from None
        try:
            data = json.loads(text[start : end + 1])
        except ValueError as exc:
            raise AnswerFormatError("unparseable JSON in model output") from exc
    if not isinstance(data, dict):
        raise AnswerFormatError("model output is JSON but not an object")
    return data


def label_key(label: str) -> tuple[int, int]:
    """D before M before S, then by number (D2 before D10)."""
    return _ORDER.get(label[:1], 9), int(label[1:]) if label[1:].isdigit() else 0


def labels_in(value: Any) -> list[str]:
    """Labels as a model wrote them: ``["D1", "M2"]``, ``"D1"``, ``"[D1][S2]"`` or ``"D1, S2"``."""
    items = value if isinstance(value, list) else [value] if isinstance(value, str) else []
    return list(dict.fromkeys(m for v in items for m in LABEL.findall(str(v))))


def markers_in(text: str) -> list[str]:
    return list(dict.fromkeys(lab for m in MARKER.finditer(text) for lab in LABEL.findall(m[1])))


@dataclass(frozen=True)
class RawClaim:
    text: str
    sources: tuple[str, ...]


@dataclass(frozen=True)
class ParsedAnswer:
    status: str
    answer: str
    claims: tuple[RawClaim, ...] | None
    """None when the model sent no ``claims`` list."""
    status_inferred: bool = False


def parse_answer(raw: str) -> ParsedAnswer:
    """The SPEC 7.2 object from the model's reply; raises :class:`AnswerFormatError`."""
    data = parse_json_object(raw)
    answer = data.get("answer")
    if answer is None and str(data.get("status") or "").strip().lower() == "no_answer":
        answer = ""
    if not isinstance(answer, str):
        raise AnswerFormatError("JSON object has no 'answer' text")
    claims: tuple[RawClaim, ...] | None = None
    if isinstance(data.get("claims"), list):
        claims = tuple(
            RawClaim(c["text"], tuple(labels_in(c.get("sources"))))
            for c in data["claims"]
            if isinstance(c, dict) and isinstance(c.get("text"), str)
        )
    status = str(data.get("status") or "").strip().lower()
    inferred = False
    if status not in _MODEL_STATUSES:
        # a blank or garbled status: judge it by what it cites (validation still downgrades it
        # if the labels do not hold), uncited = no_answer
        inferred = True
        status = "answered" if claims or markers_in(answer) else "no_answer"
    return ParsedAnswer(status, answer.strip(), claims, inferred)


@dataclass(frozen=True)
class Validation:
    status: AnswerStatus
    text: str
    claims: tuple[Claim, ...]
    used_labels: tuple[str, ...]
    removed_labels: tuple[str, ...] = ()
    """Labels the model used that name no evidence."""
    dropped_claims: tuple[str, ...] = ()
    """Texts of claims left without a valid source."""
    downgraded: bool = False
    """Strict mode turned the answer into ``no_answer`` (no valid claim was left)."""
    claims_from_text: bool = False
    """The model sent no claims; they were read from the cited sentences of the answer."""
    status_inferred: bool = False

    def as_dict(self) -> dict[str, Any]:
        return {
            "removed_labels": list(self.removed_labels),
            "dropped_claims": list(self.dropped_claims),
            "downgraded": self.downgraded,
            "claims_from_text": self.claims_from_text,
            "status_inferred": self.status_inferred,
            "claims_kept": len(self.claims),
            "used_labels": list(self.used_labels),
        }


def _tidy(text: str) -> str:
    text = re.sub(r"[ \t]{2,}", " ", text)
    return re.sub(r"\s+([.,;:!?])", r"\1", text).strip()


def _strip_markers(text: str) -> str:
    return _tidy(" ".join(MARKER.sub(" ", text).split()))


def _keep_valid(text: str, known: set[str]) -> str:
    """Markers reduced to their valid labels: ``[D1, X9]`` -> ``[D1]``, ``[X9]`` -> nothing."""

    def repl(m: re.Match[str]) -> str:
        keep = [lab for lab in LABEL.findall(m[1]) if lab in known]
        return "".join(f"[{lab}]" for lab in keep)

    return _tidy(MARKER.sub(repl, text))


def _claims_from_text(answer: str) -> tuple[RawClaim, ...]:
    """Each sentence of the answer that carries a label becomes a claim citing those labels."""
    out = []
    for sentence in _SENTENCE.split(answer):
        labels = markers_in(sentence)
        if sentence.strip() and labels:
            out.append(RawClaim(sentence.strip(), tuple(labels)))
    return tuple(out)


def no_answer(**extra: Any) -> Validation:
    return Validation("no_answer", NO_ANSWER_MESSAGE, (), (), **extra)


def validate(parsed: ParsedAnswer, labels: Iterable[str], *, strict: bool = True) -> Validation:
    """Check the parsed answer against the labels of the evidence it was given."""
    known = set(labels)
    if parsed.status == "no_answer":
        return no_answer(status_inferred=parsed.status_inferred)
    raw_claims = parsed.claims
    from_text = False
    if not raw_claims:
        raw_claims, from_text = _claims_from_text(parsed.answer), True
    claimed = set(markers_in(parsed.answer))
    claims: list[Claim] = []
    dropped: list[str] = []
    for c in raw_claims:
        cited = list(dict.fromkeys([*c.sources, *markers_in(c.text)]))
        claimed |= set(cited)
        valid = tuple(lab for lab in cited if lab in known)
        text = _strip_markers(c.text)
        if valid and text:
            claims.append(Claim(text=text, sources=valid))
        elif text:
            dropped.append(text)
    removed = tuple(sorted(claimed - known, key=label_key))
    used = {lab for c in claims for lab in c.sources} | (set(markers_in(parsed.answer)) & known)
    if not claims and strict:
        return no_answer(
            removed_labels=removed,
            dropped_claims=tuple(dropped),
            downgraded=True,
            claims_from_text=from_text,
            status_inferred=parsed.status_inferred,
        )
    status: AnswerStatus = "partial" if parsed.status == "partial" else "answered"
    return Validation(
        status=status,
        text=_keep_valid(parsed.answer, known),
        claims=tuple(claims),
        used_labels=tuple(sorted(used, key=label_key)),
        removed_labels=removed,
        dropped_claims=tuple(dropped),
        claims_from_text=from_text,
        status_inferred=parsed.status_inferred,
    )
