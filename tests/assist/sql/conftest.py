"""Fixtures of the model-written SQL tests: the demo database and doc index the graph and API
tests share (``tests/assist/graph/fixtures.py``), and a fresh schema cache per test."""

from __future__ import annotations

from collections.abc import Iterator

import pytest

from de_assist.sql import schema
from tests.assist.graph.fixtures import _no_tiktoken, demo_db, doc_index

__all__ = ["_no_tiktoken", "demo_db", "doc_index"]


@pytest.fixture(autouse=True)
def _fresh_schema_cache() -> Iterator[None]:
    """The schema context is cached per process; a test that changes tables must not see the
    context of an earlier one."""
    schema.clear_cache()
    yield
    schema.clear_cache()
