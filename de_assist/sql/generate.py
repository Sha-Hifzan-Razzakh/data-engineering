"""Write SQL for a question with a model, check it, run it, repair it once (SPEC 16.5).

:class:`SqlWriter` renders the ``sql.v1`` prompt (``de_assist.answer.prompts``: the schema
context, the question, the current time, the as-of time and its rule) and parses the model's
``{"sql", "explanation"}``. :func:`write_and_run` is the loop the workflow, the API and the CLI
share:

1. write; an empty ``sql`` means the model says the tables cannot answer: stop, nothing runs;
2. validate (``de_assist.sql.validate``); a rejection is fed back as the problem of a repair;
3. run (``de_assist.sql.executor``); a database error (unknown column, timeout, ...) is fed back
   likewise;
4. at most ``sql.max_attempts`` tries in all (default 2: the first and one repair). A failure of
   the model call itself is not repaired.

Every attempt is kept (SQL, explanation, problems, error) for the trace, the API and the eval.

:class:`ScriptedSqlLLM` is the offline fake: a mapping from questions to SQL (a list gives one
query per attempt, so a repair can be tested). The offline profile uses it with
:data:`OFFLINE_SCRIPT`, a few demo questions; any other question gets ``{"sql": ""}``.
"""

from __future__ import annotations

import asyncio
import json
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import psycopg
from llama_index.core.base.llms.types import (
    ChatMessage,
    CompletionResponse,
    CompletionResponseGen,
    LLMMetadata,
    MessageRole,
)
from llama_index.core.llms import LLM
from llama_index.core.llms.callbacks import llm_completion_callback
from llama_index.core.llms.custom import CustomLLM
from pydantic import Field

from de_assist.answer import prompts
from de_assist.answer.citations import AnswerFormatError, parse_json_object
from de_assist.answer.prompts import RenderedPrompt
from de_assist.answer.usage import Usage, llm_usage
from de_assist.config import AssistConfig, SqlConfig
from de_assist.sql.executor import FreeSqlRunner
from de_assist.sql.validate import SqlRejected
from de_assist.types import QueryResult

_FENCE = re.compile(r"^```(?:sql)?\s*|\s*```$", re.IGNORECASE)
ERROR_CHARS = 600


# --------------------------------------------------------------------------- writing
@dataclass
class SqlDraft:
    """One model reply: the SQL it wrote (may be empty), its explanation, the raw text."""

    sql: str
    explanation: str
    raw: str
    prompt: RenderedPrompt
    usage: Usage = field(default_factory=Usage)
    error: str | None = None
    """The reply was not the JSON asked for (the SQL is then empty)."""


def parse_sql_reply(raw: str) -> tuple[str, str]:
    """``(sql, explanation)`` from the model's JSON; :class:`AnswerFormatError` if none."""
    data = parse_json_object(raw)
    sql = data.get("sql")
    explanation = data.get("explanation")
    text = _FENCE.sub("", sql.strip()) if isinstance(sql, str) else ""
    return text.strip().rstrip(";").strip(), explanation if isinstance(explanation, str) else ""


class SqlWriter:
    """The SQL model behind the ``sql.v1`` prompt."""

    def __init__(
        self,
        llm: LLM,
        *,
        config: SqlConfig,
        clock: Callable[[], datetime] | None = None,
        model_name: str | None = None,
    ) -> None:
        prompts.get(config.prompt_version)  # an unknown version fails here, not per question
        self.llm = llm
        self.config = config
        self.clock = clock or (lambda: datetime.now(UTC))
        self.model_name = model_name or getattr(llm, "model", None) or type(llm).__name__

    async def write(
        self,
        question: str,
        *,
        schema: str,
        as_of: datetime | None = None,
        previous: tuple[str, str] | None = None,
    ) -> SqlDraft:
        rendered = prompts.build_sql_prompt(
            question,
            schema=schema,
            now=self.clock(),
            as_of=as_of,
            limit=self.config.limit,
            previous=previous,
            version=self.config.prompt_version,
        )
        response = await self.llm.achat(
            [
                ChatMessage(role=MessageRole.SYSTEM, content=rendered.system),
                ChatMessage(role=MessageRole.USER, content=rendered.user),
            ]
        )
        raw = response.message.content or ""
        usage = llm_usage(response, [rendered.system, rendered.user], raw)
        try:
            sql, explanation = parse_sql_reply(raw)
        except AnswerFormatError as exc:
            return SqlDraft("", "", raw, rendered, usage, error=str(exc))
        return SqlDraft(sql, explanation, raw, rendered, usage)


# --------------------------------------------------------------------------- the loop
@dataclass
class SqlAttempt:
    """One try: what the model wrote and what became of it."""

    sql: str
    explanation: str = ""
    valid: bool = False
    problems: list[str] = field(default_factory=list)
    """Why the validator refused it (or the reply was not JSON)."""
    error: str | None = None
    """The database's error when it ran."""
    rows: int | None = None
    prompt_sha256: str | None = None
    raw: str | None = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "sql": self.sql,
            "explanation": self.explanation,
            "valid": self.valid,
            "problems": list(self.problems),
            "error": self.error,
            "rows": self.rows,
            "prompt_sha256": self.prompt_sha256,
            "raw": self.raw,
        }


@dataclass
class SqlOutcome:
    """Every attempt for one question, and the result when one ran."""

    question: str
    attempts: list[SqlAttempt] = field(default_factory=list)
    result: QueryResult | None = None
    usage: Usage = field(default_factory=Usage)
    failure: str | None = None
    """``no_sql`` (the model wrote none), ``rejected``, ``database`` or ``model``."""
    error: str | None = None
    prompt_version: str | None = None
    model: str | None = None
    replayed: bool = False
    """A re-run: the stored SQL ran again, no model was asked."""

    @property
    def sql(self) -> str | None:
        """The SQL that ran (or the last one tried)."""
        if self.result is not None:
            return self.result.generated_sql
        return self.attempts[-1].sql if self.attempts else None

    @property
    def reason(self) -> str:
        """One line for the analysis checks when nothing ran."""
        last = self.attempts[-1] if self.attempts else None
        n = len(self.attempts)
        tries = f"after {n} attempt{'s' if n != 1 else ''}"
        if self.failure == "no_sql":
            why = (last.explanation if last else "") or "no explanation"
            return f"the SQL model wrote no query: {why}"
        if self.failure == "rejected" and last is not None:
            return f"model-written SQL rejected {tries}: " + "; ".join(last.problems)
        if self.failure == "database" and last is not None:
            return f"model-written SQL failed in the database {tries}: {last.error}"
        return f"the SQL model failed: {self.error}"

    def as_dict(self) -> dict[str, Any]:
        return {
            "question": self.question,
            "sql": self.sql,
            "ran": self.result is not None,
            "rows": None if self.result is None else self.result.row_count,
            "failure": self.failure,
            "error": self.error,
            "replayed": self.replayed,
            "prompt_version": self.prompt_version,
            "model": self.model,
            "attempts": [a.as_dict() for a in self.attempts],
            "usage": self.usage.as_dict(),
        }


def _db_error(exc: BaseException) -> str:
    """The database's message (first line, plus its hint) for a repair prompt."""
    text = str(exc).strip()
    first = text.splitlines()[0] if text else type(exc).__name__
    hint = getattr(getattr(exc, "diag", None), "message_hint", None)
    out = f"{type(exc).__name__}: {first}" + (f" (hint: {hint})" if hint else "")
    return out[:ERROR_CHARS]


async def write_and_run(
    question: str,
    *,
    writer: SqlWriter,
    runner: FreeSqlRunner,
    as_of: datetime | None = None,
    max_attempts: int | None = None,
    run: bool = True,
) -> SqlOutcome:
    """Write, check and (with ``run``) run SQL for ``question``; repair after a rejection or a
    database error until ``max_attempts`` (default ``sql.max_attempts``). Never raises for the
    model's or the database's failures: they are in the outcome."""
    tries = max_attempts or writer.config.max_attempts
    out = SqlOutcome(
        question=question, prompt_version=writer.config.prompt_version, model=writer.model_name
    )
    try:
        schema = await asyncio.to_thread(runner.schema)
    except psycopg.Error as exc:
        out.failure, out.error = "database", _db_error(exc)
        return out
    previous: tuple[str, str] | None = None
    for _ in range(tries):
        try:
            draft = await writer.write(
                question, schema=schema.text(), as_of=as_of, previous=previous
            )
        except Exception as exc:  # the model call failed: not something a repair fixes
            out.failure, out.error = "model", f"{type(exc).__name__}: {str(exc)[:300]}"
            return out
        out.usage = out.usage + draft.usage
        attempt = SqlAttempt(
            sql=draft.sql,
            explanation=draft.explanation,
            prompt_sha256=draft.prompt.sha256,
            raw=draft.raw,
        )
        out.attempts.append(attempt)
        if draft.error is not None:
            attempt.problems = [f"the reply was not the JSON asked for ({draft.error})"]
            out.failure = "rejected"
            previous = (draft.raw[:2000], attempt.problems[0])
            continue
        if not draft.sql:
            out.failure = "no_sql"
            return out
        check = await asyncio.to_thread(runner.check, draft.sql)
        attempt.valid = check.ok
        if not check.ok:
            attempt.problems = list(check.problems)
            out.failure = "rejected"
            previous = (draft.sql, "rejected: " + "; ".join(check.problems))
            continue
        if not run:
            out.failure = None
            return out
        try:
            result = await asyncio.to_thread(runner.run, draft.sql, question=question, as_of=as_of)
        except SqlRejected as exc:  # the schema moved between check and run
            attempt.valid, attempt.problems = False, list(exc.problems)
            out.failure = "rejected"
            previous = (draft.sql, "rejected: " + "; ".join(exc.problems))
            continue
        except psycopg.Error as exc:
            attempt.error = _db_error(exc)
            out.failure = "database"
            previous = (draft.sql, f"database error: {attempt.error}")
            continue
        attempt.rows = result.row_count
        out.result, out.failure = result, None
        return out
    return out


async def replay(
    question: str, sql: str, *, runner: FreeSqlRunner, as_of: datetime | None = None
) -> SqlOutcome:
    """A re-run: the SQL an earlier analysis ran, validated and run again (no model call), so
    the re-run reads the same query over today's data and compares with the original."""
    out = SqlOutcome(question=question, replayed=True)
    attempt = SqlAttempt(sql=sql)
    out.attempts.append(attempt)
    try:
        result = await asyncio.to_thread(runner.run, sql, question=question, as_of=as_of)
    except SqlRejected as exc:
        attempt.problems, out.failure = list(exc.problems), "rejected"
        return out
    except psycopg.Error as exc:
        attempt.error, out.failure = _db_error(exc), "database"
        return out
    attempt.valid, attempt.rows = True, result.row_count
    out.result = result
    return out


# --------------------------------------------------------------------------- offline fake
def _norm(question: str) -> str:
    return " ".join(re.findall(r"[a-z0-9_]+", question.lower()))


#: The offline profile's SQL writer knows these questions (the demo database's tables).
OFFLINE_SCRIPT: Mapping[str, str] = {
    "how many entities does each pipeline load by load type": (
        "SELECT pipeline_id, load_type, count(*) AS entities FROM ctl.pipeline_entity"
        " GROUP BY pipeline_id, load_type ORDER BY pipeline_id, load_type"
    ),
    "how many runs did each pipeline have by status": (
        "SELECT pipeline_id, status, count(*) AS runs FROM ctl.run"
        " GROUP BY pipeline_id, status ORDER BY pipeline_id, status"
    ),
    "which steps failed": (
        "SELECT s.run_id, r.pipeline_id, s.step_no, s.step, s.entity, s.message"
        " FROM ctl.step_log AS s JOIN ctl.run AS r ON r.run_id = s.run_id"
        " WHERE s.status = 'failed' ORDER BY s.run_id, s.step_no"
    ),
    "how many quarantined rows did each run have": (
        "SELECT run_id, pipeline_id, rows_quarantined FROM ctl.run"
        " WHERE rows_quarantined > 0 ORDER BY run_id"
    ),
    "what are the total closing balances by month": (
        "SELECT month_start, count(*) AS accounts, sum(closing_balance_aed) AS closing_balance_aed"
        " FROM gold.agg_account_month GROUP BY month_start ORDER BY month_start"
    ),
}


class ScriptedSqlLLM(CustomLLM):
    """Offline stand-in for the SQL model: answers the questions of ``script`` (matched on
    their words, case and punctuation ignored) with their SQL. A list value gives one query
    per attempt (the second for the repair). Tests and the offline profile only."""

    model: str = "scripted-sql"
    script: dict[str, Any] = Field(default_factory=dict)
    prompts: list[str] = Field(default_factory=list)

    @classmethod
    def class_name(cls) -> str:
        return "ScriptedSqlLLM"

    @property
    def metadata(self) -> LLMMetadata:
        return LLMMetadata(
            model_name=self.model, is_chat_model=False, context_window=128_000, num_output=2048
        )

    def _answer(self, prompt: str) -> str:
        self.prompts.append(prompt)
        tail = prompt.rsplit("Question:", 1)[-1].strip()
        question = tail.splitlines()[0] if tail else ""
        script = {_norm(k): v for k, v in self.script.items()}
        value = script.get(_norm(question))
        attempt = 1 if "<previous_attempt>" in prompt else 0
        if isinstance(value, list | tuple):
            value = value[min(attempt, len(value) - 1)] if value else ""
        if not value:
            reply = {"sql": "", "explanation": "the scripted SQL writer has no query for this"}
        else:
            reply = {"sql": str(value), "explanation": "scripted"}
        return json.dumps(reply)

    @llm_completion_callback()
    def complete(self, prompt: str, formatted: bool = False, **kwargs: Any) -> CompletionResponse:
        return CompletionResponse(text=self._answer(prompt))

    @llm_completion_callback()
    def stream_complete(
        self, prompt: str, formatted: bool = False, **kwargs: Any
    ) -> CompletionResponseGen:
        text = self._answer(prompt)
        yield CompletionResponse(text=text, delta=text)


def sql_model_name(config: AssistConfig) -> str:
    """The SQL model's name as health reports it (the scripted fake offline)."""
    model = config.sql_model
    return "scripted-sql" if model.provider == "fake" else model.model


def build_sql_writer(
    config: AssistConfig,
    *,
    env: Mapping[str, str] | None = None,
    llm: LLM | None = None,
    clock: Callable[[], datetime] | None = None,
    script: Mapping[str, str | Sequence[str]] | None = None,
) -> SqlWriter:
    """The writer for the config: ``sql.llm`` (else the planner model); the offline fake
    (provider ``fake``) is the scripted writer over ``script`` (default :data:`OFFLINE_SCRIPT`)."""
    from de_assist.providers.llms import build_llm

    model = config.sql_model
    if llm is None:
        if model.provider == "fake":
            llm = ScriptedSqlLLM(script=dict(script if script is not None else OFFLINE_SCRIPT))
        else:
            llm = build_llm(model, env=env)
    name = getattr(llm, "model", None) or model.model
    return SqlWriter(llm, config=config.sql, clock=clock, model_name=str(name))


__all__ = [
    "OFFLINE_SCRIPT",
    "ScriptedSqlLLM",
    "SqlAttempt",
    "SqlDraft",
    "SqlOutcome",
    "SqlWriter",
    "build_sql_writer",
    "parse_sql_reply",
    "replay",
    "sql_model_name",
    "write_and_run",
]
