"""Known issue A8: one tiktoken load per process, shared by chunking and usage estimates."""

from __future__ import annotations

import logging
from collections.abc import Iterator
from typing import Any

import pytest

from de_assist.answer import usage
from de_assist.ingestion import tokens

tiktoken = pytest.importorskip("tiktoken")

#: Taken at collection, before any fixture runs: the graph/API tests replace ``usage._encoding``
#: for the rest of the session (their ``_no_tiktoken``), and these tests need the real one.
_USAGE_ENCODING = usage._encoding


@pytest.fixture(autouse=True)
def _fresh(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    monkeypatch.setattr(usage, "_encoding", _USAGE_ENCODING)
    monkeypatch.delenv(tokens.TOKENIZER_ENV, raising=False)
    tokens.reset_encoding_cache()
    yield
    tokens.reset_encoding_cache()


class _Encoding:
    def encode(self, text: str, **kwargs: Any) -> list[int]:
        return list(range(len(text)))  # one "token" per character: easy to tell from words

    def decode(self, ids: list[int]) -> str:
        return "x" * len(ids)


def test_a_failed_download_is_tried_once_per_process(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    calls: list[str] = []

    def refused(name: str) -> Any:
        calls.append(name)
        raise ConnectionError("download of cl100k_base.tiktoken refused")

    monkeypatch.setattr(tiktoken, "get_encoding", refused)
    with caplog.at_level(logging.WARNING, logger=tokens.__name__):
        for _ in range(3):
            assert usage.estimate_tokens("one two three") == 4  # the word estimate
        assert usage.llm_usage(None, ["a b c"], "d").estimated
        assert tokens.Tokenizer("tiktoken").name == "words-1.33"
        assert tokens.get_tokenizer("tiktoken").count("one two three") == 4
    assert calls == ["cl100k_base"]
    assert caplog.text.count("tiktoken unavailable") == 1
    assert "ASSIST_TOKENIZER=words" in caplog.text


def test_a_loaded_encoding_is_shared(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[str] = []

    def loaded(name: str) -> _Encoding:
        calls.append(name)
        return _Encoding()

    monkeypatch.setattr(tiktoken, "get_encoding", loaded)
    assert usage.estimate_tokens("abc def") == 7
    tok = tokens.get_tokenizer("tiktoken")
    assert tok.name == "tiktoken-cl100k" and tok.count("abcd") == 4
    assert calls == ["cl100k_base"]


def test_assist_tokenizer_words_skips_tiktoken(monkeypatch: pytest.MonkeyPatch) -> None:
    def never(name: str) -> Any:
        raise AssertionError("tiktoken must not be loaded")

    monkeypatch.setattr(tiktoken, "get_encoding", never)
    monkeypatch.setenv(tokens.TOKENIZER_ENV, "words")
    assert tokens.cl100k_encoding() is None
    assert usage.estimate_tokens("one two three") == 4
    assert tokens.get_tokenizer("tiktoken").name == "words-1.33"

    # the index fingerprint says which tokenizer chunked, so the collection follows the setting
    from de_assist.config import load_config
    from de_assist.settings import AssistSettings

    settings = AssistSettings.from_env({"ASSIST_PROFILE": "default"})
    cfg = load_config(settings=settings)
    assert cfg.chunking.tokenizer == "tiktoken"
    words_name = cfg.collection_name
    monkeypatch.setattr(tiktoken, "get_encoding", lambda name: _Encoding())
    monkeypatch.delenv(tokens.TOKENIZER_ENV)
    tokens.reset_encoding_cache()
    assert cfg.collection_name != words_name
