from __future__ import annotations

import io
import json
import logging

import pytest

from de_core.observe import get_logger, setup_logging, timed
from de_core.runtime import current_run, run_context, step_context


@pytest.fixture
def stream() -> io.StringIO:
    buf = io.StringIO()
    setup_logging(logging.INFO, stream=buf)
    return buf


def _lines(buf: io.StringIO) -> list[dict[str, object]]:
    return [json.loads(line) for line in buf.getvalue().splitlines()]


def test_every_log_line_is_json_with_run_id(stream: io.StringIO) -> None:
    log = get_logger("e1.test")
    with run_context("e1_p1_core_banking", run_id="r-42"), step_context("extract"):
        log.info("extracted %d rows", 480, extra={"rows": 480})
        log.warning("slow page")
    lines = _lines(stream)
    assert len(lines) == 2
    for line in lines:
        assert line["run_id"] == "r-42"
        assert line["pipeline_id"] == "e1_p1_core_banking"
        assert line["step"] == "extract"
    assert lines[0]["message"] == "extracted 480 rows"
    assert lines[0]["rows"] == 480


def test_log_outside_a_run_has_null_run_id(stream: io.StringIO) -> None:
    get_logger("e1.test").info("idle")
    assert _lines(stream)[0]["run_id"] is None


def test_run_context_nests_and_restores() -> None:
    assert current_run() is None
    with run_context("outer", params={"from": "2021-01-01"}) as outer:
        assert outer.params["from"] == "2021-01-01"
        with run_context("inner") as inner:
            assert current_run() is inner
        assert current_run() is outer
    assert current_run() is None


def test_timed_logs_duration_ms(stream: io.StringIO) -> None:
    log = get_logger("e1.test")
    with run_context("p"):
        with timed(log, "merge", entity="transaction"):
            pass

        @timed(log, "load")
        def load() -> int:
            return 1

        assert load() == 1
    lines = _lines(stream)
    assert [line["message"] for line in lines] == ["merge finished", "load finished"]
    assert all(isinstance(line["duration_ms"], float) for line in lines)
    assert lines[0]["entity"] == "transaction"
    assert lines[0]["status"] == "ok"


def test_timed_marks_errors(stream: io.StringIO) -> None:
    with pytest.raises(RuntimeError), timed(get_logger("e1.test"), "boom"):
        raise RuntimeError
    assert _lines(stream)[0]["status"] == "error"
