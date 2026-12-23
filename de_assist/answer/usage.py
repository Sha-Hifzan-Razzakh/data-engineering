"""Token and cost accounting for one LLM call (policy-intel ``query_engine._llm_tokens``).

Provider-reported counts win; without them the prompt and the reply are estimated. The estimate
uses tiktoken's ``cl100k_base`` when its encoding can be loaded, otherwise a word count. The
fallback matters: tiktoken downloads the encoding on first use, and a sandbox or an air-gapped
host refuses that, so counting must never depend on the network. The encoding comes from
``de_assist.ingestion.tokens.cl100k_encoding``, which tries the download once per process.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from de_assist.ingestion.tokens import cl100k_encoding


@dataclass(frozen=True)
class Usage:
    tokens_in: int = 0
    tokens_out: int = 0
    estimated: bool = False
    """True when at least one count is an estimate, not the provider's."""
    cost_usd: float = 0.0
    """What the provider reported (OpenRouter's ``usage.cost``); 0 when it reports nothing."""

    def __add__(self, other: Usage) -> Usage:
        return Usage(
            self.tokens_in + other.tokens_in,
            self.tokens_out + other.tokens_out,
            self.estimated or other.estimated,
            round(self.cost_usd + other.cost_usd, 8),
        )

    def as_dict(self) -> dict[str, Any]:
        return {
            "tokens_in": self.tokens_in,
            "tokens_out": self.tokens_out,
            "estimated": self.estimated,
            "cost_usd": self.cost_usd,
        }


def _encoding() -> Any:
    """tiktoken's encoding, or None: the process-wide loader the chunker uses too, which tries
    once and remembers a failure (``ASSIST_TOKENIZER=words`` skips it)."""
    return cl100k_encoding()


def estimate_tokens(text: str) -> int:
    """Tokens in ``text``: exact with tiktoken, else about 1.33 tokens per word (deterministic)."""
    if not text or not text.strip():
        return 0
    enc = _encoding()
    if enc is not None:
        return len(enc.encode(text, disallowed_special=()))
    return max(1, round(len(text.split()) * 1.33))


def _get(obj: Any, key: str) -> Any:
    if isinstance(obj, Mapping):
        return obj.get(key)
    return getattr(obj, key, None)


def _reported(response: Any) -> tuple[int, int, float] | None:
    """(prompt, completion, cost) as the provider reported them, from the places LlamaIndex
    clients put them: ``additional_kwargs`` (OpenAI client), the message's ``additional_kwargs``
    (custom LLMs) or ``raw.usage``."""
    message = getattr(response, "message", None)
    for kw in (
        getattr(response, "additional_kwargs", None),
        getattr(message, "additional_kwargs", None),
    ):
        if isinstance(kw, Mapping) and kw.get("prompt_tokens") is not None:
            return (
                int(kw.get("prompt_tokens") or 0),
                int(kw.get("completion_tokens") or 0),
                float(kw.get("cost") or 0.0),
            )
    raw = getattr(response, "raw", None)
    usage = _get(raw, "usage") if raw is not None else None
    if usage is None:
        return None
    prompt = _get(usage, "prompt_tokens") or _get(usage, "input_tokens")
    if prompt is None:
        return None
    completion = _get(usage, "completion_tokens") or _get(usage, "output_tokens") or 0
    cost = _get(usage, "cost") or 0.0
    try:
        return int(prompt), int(completion), float(cost)
    except (TypeError, ValueError):
        return None


def llm_usage(response: Any, prompt_texts: Sequence[str], output_text: str) -> Usage:
    """Usage of one call: the provider's numbers, else estimates of the prompt and the reply."""
    reported = _reported(response)
    if reported is not None:
        tokens_in, tokens_out, cost = reported
        return Usage(tokens_in, tokens_out, False, cost)
    return Usage(sum(estimate_tokens(t) for t in prompt_texts), estimate_tokens(output_text), True)
