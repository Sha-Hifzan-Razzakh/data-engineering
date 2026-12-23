"""Writing SQL (SPEC 16.5): the sql.v1 prompt, the reply, the repair loop and the offline fake."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime
from typing import Any

import psycopg
import pytest
from llama_index.core.base.llms.types import ChatMessage, MessageRole

from de_assist.answer import prompts
from de_assist.answer.citations import AnswerFormatError
from de_assist.config import SqlConfig
from de_assist.data.executor import CatalogQueryRunner
from de_assist.providers.llms import EvidenceEchoLLM
from de_assist.sql.executor import FreeSqlRunner
from de_assist.sql.generate import (
    OFFLINE_SCRIPT,
    ScriptedSqlLLM,
    SqlWriter,
    parse_sql_reply,
    replay,
    write_and_run,
)
from de_assist.sql.schema import SchemaContext, TableInfo
from de_assist.sql.validate import SqlRejected, Validation, check_sql
from de_assist.types import AsOf, QueryResult
from de_core.inspect.demo import DemoSummary

NOW = datetime(2026, 12, 20, 9, 0, tzinfo=UTC)
CFG = SqlConfig(enabled=True)
Q = "How many runs per status?"


class FakeRunner:
    """A runner without a database: checks with the real validator, 'runs' by script."""

    def __init__(self, fail_first: Exception | None = None) -> None:
        self.ran: list[str] = []
        self.fail_first = fail_first

    def schema(self, *, refresh: bool = False) -> SchemaContext:
        return SchemaContext(
            tables=(TableInfo("ctl.run", "table", "Runs.", ()),),
            allow=tuple(CFG.allow),
            built_at=NOW,
        )

    def check(self, sql: str) -> Validation:
        return check_sql(
            sql, allow=CFG.allow, deny_functions=CFG.deny_functions, tables={"ctl.run"}
        )

    def run(self, sql: str, *, question: str | None = None, as_of: datetime | None = None) -> Any:
        v = self.check(sql).require()
        self.ran.append(v.sql)
        if self.fail_first is not None:
            exc, self.fail_first = self.fail_first, None
            raise exc
        return QueryResult(
            name="free_sql",
            params={"question": question, "sql": v.sql},
            columns=("status", "runs"),
            rows=(("succeeded", 3),),
            row_count=1,
            truncated=False,
            as_of=AsOf(analysed_at=NOW),
            sql_sha256="x",
            generated_sql=v.sql,
        )


def writer(script: dict[str, Any]) -> tuple[SqlWriter, ScriptedSqlLLM]:
    llm = ScriptedSqlLLM(script=script)
    return SqlWriter(llm, config=CFG, clock=lambda: NOW), llm


def go(coro: Any) -> Any:
    return asyncio.run(coro)


# --- the prompt and the reply ------------------------------------------------------------------


def test_the_prompt_holds_schema_question_time_and_rules() -> None:
    p = prompts.build_sql_prompt(Q, schema="ctl.run (~14 rows)", now=NOW, limit=50)
    assert p.version == "sql.v1"
    assert "schema-qualified" in p.system and "At most 50 rows" in p.system
    assert "No as-of time is given" in p.system and "PII" in p.system
    assert "Current time (UTC): 2026-12-20T09:00:00Z" in p.user
    assert "<schema>\nctl.run (~14 rows)\n</schema>" in p.user
    assert p.user.rstrip().endswith(f"Question: {Q}")
    at = datetime(2026, 12, 18, tzinfo=UTC)
    p2 = prompts.build_sql_prompt(Q, schema="x", now=NOW, as_of=at, previous=("SELECT 1", "bad"))
    assert "asked as of 2026-12-18T00:00:00Z" in p2.system and "_updated_at <=" in p2.system
    assert "Asked as of (UTC): 2026-12-18T00:00:00Z" in p2.user
    assert "<previous_attempt>\nSQL: SELECT 1\nProblem: bad\n</previous_attempt>" in p2.user
    assert p.sha256 != p2.sha256


def test_parse_the_reply() -> None:
    assert parse_sql_reply('{"sql": "SELECT 1;", "explanation": "one"}') == ("SELECT 1", "one")
    fenced = '```json\n{"sql": "```sql\\nSELECT 1\\n```", "explanation": 3}\n```'
    assert parse_sql_reply(fenced) == ("SELECT 1", "")
    assert parse_sql_reply('{"sql": ""}') == ("", "")
    with pytest.raises(AnswerFormatError):
        parse_sql_reply("no json here")


def test_the_scripted_fake_matches_questions_by_their_words() -> None:
    llm = ScriptedSqlLLM(script={"How many runs?": ["SELECT bad", "SELECT good"]})
    first = llm.chat([ChatMessage(role=MessageRole.USER, content="Question: how many RUNS")])
    assert json.loads(first.message.content or "")["sql"] == "SELECT bad"
    repair = llm.chat(
        [
            ChatMessage(
                role=MessageRole.USER,
                content="<previous_attempt>x</previous_attempt>\nQuestion: How many runs?",
            )
        ]
    )
    assert json.loads(repair.message.content or "")["sql"] == "SELECT good"
    other = llm.chat([ChatMessage(role=MessageRole.USER, content="Question: something else")])
    assert json.loads(other.message.content or "")["sql"] == ""
    assert OFFLINE_SCRIPT  # the offline profile's few demo questions


# --- the loop ----------------------------------------------------------------------------------


def test_a_valid_query_runs_once() -> None:
    w, llm = writer({Q: "SELECT status, count(*) AS runs FROM ctl.run GROUP BY status"})
    runner = FakeRunner()
    out = go(write_and_run(Q, writer=w, runner=runner))  # type: ignore[arg-type]
    assert out.result is not None and out.failure is None and len(out.attempts) == 1
    assert out.attempts[0].valid and out.attempts[0].rows == 1
    assert runner.ran == [out.result.generated_sql]
    assert out.prompt_version == "sql.v1" and out.model == "scripted-sql"
    assert out.usage.tokens_in > 0 and len(llm.prompts) == 1
    d = out.as_dict()
    assert d["ran"] and d["rows"] == 1 and d["attempts"][0]["prompt_sha256"]


def test_a_rejection_is_repaired_with_its_reasons() -> None:
    w, llm = writer({Q: ["SELECT * FROM silver.client", "SELECT count(*) AS runs FROM ctl.run"]})
    out = go(write_and_run(Q, writer=w, runner=FakeRunner()))  # type: ignore[arg-type]
    assert out.result is not None and len(out.attempts) == 2
    assert not out.attempts[0].valid and "silver.client" in out.attempts[0].problems[0]
    assert "<previous_attempt>" in llm.prompts[1] and "silver.client" in llm.prompts[1]
    assert "rejected:" in llm.prompts[1]


def test_a_database_error_is_repaired_with_the_error() -> None:
    w, llm = writer({Q: ["SELECT nope FROM ctl.run", "SELECT count(*) AS runs FROM ctl.run"]})
    err = psycopg.errors.UndefinedColumn('column "nope" does not exist')
    out = go(write_and_run(Q, writer=w, runner=FakeRunner(fail_first=err)))  # type: ignore[arg-type]
    assert out.result is not None and len(out.attempts) == 2
    assert out.attempts[0].valid and "UndefinedColumn" in (out.attempts[0].error or "")
    assert "database error" in llm.prompts[1] and '"nope"' in llm.prompts[1]


def test_attempts_are_capped_and_the_reason_says_why() -> None:
    w, _ = writer({Q: "SELECT * FROM src.transaction"})
    out = go(write_and_run(Q, writer=w, runner=FakeRunner()))  # type: ignore[arg-type]
    assert out.result is None and out.failure == "rejected" and len(out.attempts) == 2
    assert out.reason.startswith("model-written SQL rejected after 2 attempts")
    assert "src.transaction" in out.reason
    one = go(write_and_run(Q, writer=w, runner=FakeRunner(), max_attempts=1))  # type: ignore[arg-type]
    assert len(one.attempts) == 1


def test_no_sql_means_the_tables_cannot_answer() -> None:
    w, _ = writer({})
    out = go(write_and_run(Q, writer=w, runner=FakeRunner()))  # type: ignore[arg-type]
    assert out.failure == "no_sql" and len(out.attempts) == 1 and out.result is None
    assert out.reason.startswith("the SQL model wrote no query")


def test_a_reply_that_is_not_json_is_repaired() -> None:
    llm = EvidenceEchoLLM(forced="not json at all")
    w = SqlWriter(llm, config=CFG, clock=lambda: NOW)
    out = go(write_and_run(Q, writer=w, runner=FakeRunner()))  # type: ignore[arg-type]
    assert out.failure == "rejected" and len(out.attempts) == 2
    assert "not the JSON asked for" in out.attempts[0].problems[0]


def test_a_failing_model_call_is_not_repaired() -> None:
    class Down(ScriptedSqlLLM):
        async def achat(self, messages: Any, **kwargs: Any) -> Any:
            raise TimeoutError("model down")

    w = SqlWriter(Down(), config=CFG, clock=lambda: NOW)
    out = go(write_and_run(Q, writer=w, runner=FakeRunner()))  # type: ignore[arg-type]
    assert out.failure == "model" and "model down" in (out.error or "") and not out.attempts


def test_check_only_does_not_run() -> None:
    w, _ = writer({Q: "SELECT count(*) AS runs FROM ctl.run"})
    runner = FakeRunner()
    out = go(write_and_run(Q, writer=w, runner=runner, run=False))  # type: ignore[arg-type]
    assert out.failure is None and out.result is None and out.attempts[0].valid
    assert runner.ran == []


def test_replay_runs_the_stored_sql_without_a_model() -> None:
    runner = FakeRunner()
    out = go(replay(Q, "SELECT count(*) AS runs FROM ctl.run", runner=runner))  # type: ignore[arg-type]
    assert out.replayed and out.result is not None and runner.ran
    bad = go(replay(Q, "DELETE FROM ctl.run", runner=runner))  # type: ignore[arg-type]
    assert bad.failure == "rejected" and "DELETE" in bad.attempts[0].problems[0]


def test_unknown_prompt_versions_fail_at_construction() -> None:
    with pytest.raises(KeyError):
        SqlWriter(ScriptedSqlLLM(), config=SqlConfig(prompt_version="sql.v9"))


# --- on the database ---------------------------------------------------------------------------


@pytest.mark.db
def test_repair_after_a_real_database_error(demo_db: DemoSummary) -> None:
    runner = FreeSqlRunner(CatalogQueryRunner(demo_db.dsn), CFG)
    w, _ = writer(
        {
            Q: [
                "SELECT no_such FROM ctl.run",
                "SELECT status, count(*) AS runs FROM ctl.run GROUP BY 1",
            ]
        }
    )
    out = go(write_and_run(Q, writer=w, runner=runner))
    assert out.result is not None and len(out.attempts) == 2
    assert "UndefinedColumn" in (out.attempts[0].error or "")
    assert dict(out.result.rows)["succeeded"] == 12
    with pytest.raises(SqlRejected):
        runner.run("SELECT * FROM src.transaction")
