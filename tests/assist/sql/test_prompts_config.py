"""The ``sql`` config section and ASSIST_FREE_SQL, and how model-written rows reach the answer
model (answer.v2, the marked evidence block) and the figure check."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pytest

from de_assist.answer import prompts
from de_assist.answer.engine import AnswerEngine
from de_assist.answer.figures import check_figures
from de_assist.config import ConfigError, SqlConfig, config_from_mapping, load_config
from de_assist.providers.llms import EvidenceEchoLLM
from de_assist.settings import AssistSettings
from de_assist.types import AsOf, Claim, Evidence, QueryResult

REPO = Path(__file__).resolve().parents[3]
T = datetime(2026, 12, 20, 9, 0, tzinfo=UTC)
SQL = "SELECT status,\n  count(*) AS runs\nFROM ctl.run\nGROUP BY status\nLIMIT 42"


def settings(**env: str) -> AssistSettings:
    base = {"ASSIST_PROFILE": "offline", "ASSIST_CONFIG": str(REPO / "configs" / "assist.yaml")}
    return AssistSettings.from_env({**base, **env})


def generated() -> QueryResult:
    return QueryResult(
        name="free_sql",
        params={"question": "runs by status?", "sql": SQL, "tables": ["ctl.run"], "limit": 500},
        columns=("status", "runs"),
        rows=(("succeeded", 12), ("failed", 1)),
        row_count=2,
        truncated=False,
        as_of=AsOf(analysed_at=T, data_as_of=T),
        sql_sha256="0" * 64,
        generated_sql=SQL,
    )


def named() -> QueryResult:
    return QueryResult(
        name="run_list",
        params={"days": 7},
        columns=("run_id",),
        rows=((7,),),
        row_count=1,
        truncated=False,
        as_of=AsOf(analysed_at=T),
        sql_sha256="1" * 64,
    )


# --- config ------------------------------------------------------------------------------------


def test_off_by_default_with_the_documented_allow_list() -> None:
    cfg = load_config(settings=settings())
    s = cfg.sql
    assert s.enabled is False and s.limit == 500 and s.max_attempts == 2
    assert s.prompt_version == "sql.v1" and s.llm is None
    assert s.allow[:2] == ["gold.*", "analytics.*"]
    assert {"ctl.run", "ctl.step_log", "ctl.match_metrics"} <= set(s.allow)
    for schema in ("src", "bronze", "silver", "quarantine", "assist", "gov"):
        assert not any(a.startswith(f"{schema}.") for a in s.allow)
    assert "pg_sleep*" in s.deny_functions and "set_config" in s.deny_functions
    assert cfg.sql_model == cfg.planner_model


def test_assist_free_sql_turns_it_on_or_off() -> None:
    assert load_config(settings=settings(ASSIST_FREE_SQL="true")).sql.enabled is True
    assert load_config(settings=settings(ASSIST_FREE_SQL="1")).sql.enabled is True
    assert load_config(settings=settings(ASSIST_FREE_SQL="")).sql.enabled is False
    assert settings(ASSIST_FREE_SQL="").free_sql is None
    on = load_config(settings=settings(ASSIST_FREE_SQL="true"))
    off = load_config(settings=settings())
    assert on.config_hash() != off.config_hash()  # an answer may change: it is in the hash


def test_env_false_wins_over_a_config_that_enables_it(tmp_path: Path) -> None:
    file = tmp_path / "assist.yaml"
    file.write_text("base: {sql: {enabled: true}}\nprofiles: {offline: {}}\n")
    assert load_config(file, settings=settings()).sql.enabled is True
    assert load_config(file, settings=settings(ASSIST_FREE_SQL="false")).sql.enabled is False


@pytest.mark.parametrize(
    ("allow", "says"),
    [
        (["gold"], "schema.table"),
        (["Gold.*"], "schema.table"),
        (["gold.x;drop"], "schema.table"),
        (["pg_catalog.*"], "system catalogs"),
        (["information_schema.tables"], "system catalogs"),
        (["pg_toast.x"], "system catalogs"),
    ],
)
def test_bad_allow_entries_are_refused(allow: list[str], says: str) -> None:
    with pytest.raises(ValueError, match=says):
        SqlConfig(allow=allow)


def test_limits_are_bounded() -> None:
    with pytest.raises(ConfigError, match="limit"):
        config_from_mapping(
            {"base": {"sql": {"limit": 5001}}, "profiles": {"offline": {}}}, "offline"
        )
    assert SqlConfig(limit=5000).limit == 5000


# --- the answer side ---------------------------------------------------------------------------


def test_the_evidence_block_marks_model_written_rows_and_shows_the_sql() -> None:
    block = prompts.render_evidence_item(Evidence("D2", "query", query=generated()))
    head, sql_line, params_line = block.splitlines()[:3]
    assert head == '<evidence label="D2" kind="query" name="free_sql" generated="true">'
    assert sql_line == "sql: SELECT status, count(*) AS runs FROM ctl.run GROUP BY status LIMIT 42"
    assert params_line.startswith("params: ") and '"sql"' not in params_line
    assert '"question": "runs by status?"' in params_line
    plain = prompts.render_evidence_item(Evidence("D1", "query", query=named()))
    assert 'generated="true"' not in plain and "\nsql:" not in plain


def test_answer_v2_is_used_only_with_model_written_rows() -> None:
    engine = AnswerEngine(EvidenceEchoLLM())
    with_sql = [Evidence("D1", "query", query=named()), Evidence("D2", "query", query=generated())]
    assert engine.version_for(with_sql) == "answer.v2"
    assert engine.version_for(with_sql[:1]) == "answer.v1"
    assert prompts.has_generated(with_sql) and not prompts.has_generated(with_sql[:1])
    v2 = prompts.get("answer.v2").system
    assert 'generated="true"' in v2 and "less certain" in v2 and "from model-written SQL" in v2
    assert prompts.get("answer.v2").user == prompts.get("answer.v1").user
    # a config that pins another version keeps it
    assert (
        AnswerEngine(EvidenceEchoLLM(), prompt_version="answer.v2").version_for([]) == "answer.v2"
    )


async def test_the_answer_records_the_version_it_used() -> None:
    engine = AnswerEngine(EvidenceEchoLLM())
    ans = await engine.answer(
        "how many runs succeeded", [Evidence("D1", "query", query=generated())]
    )
    assert ans.prompt_version == "answer.v2"
    assert engine.last_trace is not None and engine.last_trace.prompt is not None
    assert engine.last_trace.prompt.version == "answer.v2"


def test_numbers_in_the_sql_text_never_support_a_figure() -> None:
    ev = [Evidence("D1", "query", query=generated())]
    report = check_figures(
        [Claim("12 runs succeeded", ("D1",)), Claim("the query read 42 rows", ("D1",))], ev
    )
    assert [c.supported for c in report.checks] == [True, False]
    assert report.claims[1].issues == ("unsupported_figure:42",)
