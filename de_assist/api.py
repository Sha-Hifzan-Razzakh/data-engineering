"""The assist HTTP API under ``/api/v1/assist`` (SPEC section 10), mounted into the Inspector.

``de_core.inspect.api.create_app`` calls :func:`install` when ``ASSIST_ENABLED`` is true and this
module imports (the ``assist`` extra is installed). Everything else is the Inspector's:

* the same ``X-API-Key`` rule (``INSPECT_API_KEY``), the same error envelope
  ``{"error": {"code", "message"}}`` with ``BAD_REQUEST`` 400, ``UNAUTHORIZED`` 401,
  ``NOT_FOUND`` 404, ``DB_UNAVAILABLE`` 503; assist adds ``UNAVAILABLE`` 503 (not
  configured, or it failed to start: the message says why) and ``RECIPE_FAILED`` 500;
* queries read through the Inspector's read-only pool (``INSPECT_DSN``); the store, the marts
  and recipe runs go through a second pool on ``ASSIST_DSN``.

The :class:`~de_assist.graph.workflow.Assistant` is built once per app, in the app's lifespan,
after the Inspector's pool is open. A build that fails (a missing API key, Qdrant down) leaves
the Inspector running and every assist route answering 503 with the reason; ``/health`` reports
it too.

``triggered_by`` of a recipe run is ``ui`` when the request carries ``X-Assist-Caller: ui`` (the
Inspector pages send it), else ``api``.

Model-written SQL (ASSIST-10, SPEC 16): ``/sql/schema``, ``/sql/generate`` and ``/sql/run``
answer only when ``sql.enabled`` (``ASSIST_FREE_SQL=true``), else 404 with a message that says
so; ``/health`` reports ``sql.enabled``; ``POST /ask`` takes ``allow_sql``.
"""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time, timedelta
from typing import Annotated, Any
from uuid import UUID

import psycopg
from fastapi import APIRouter, Body, Depends, FastAPI, Header, Query, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field
from starlette.concurrency import run_in_threadpool

from de_assist import __version__
from de_assist.analytics.recipe import RecipeError, RecipeParamsError, UnknownRecipe
from de_assist.answer.trace import jsonify
from de_assist.data.errors import QueryParamsError, UnknownQuery
from de_assist.db.store import AnalysisFilters, AnalysisStore
from de_assist.sql.errors import SqlRejected
from de_assist.types import MartResult, QueryResult, TriggeredBy
from de_core.inspect.api import MAX_PAGE_SIZE, DbUnavailable, PageNo, PageSize, require_api_key
from de_core.inspect.api import error as error_response
from de_core.inspect.errors import BadRequest, NotFound

log = logging.getLogger(__name__)

PREFIX = "/api/v1/assist"
CALLER_HEADER = "X-Assist-Caller"
MAX_QUESTION_CHARS = 2000
MAX_SQL_CHARS = 20_000
SQL_OFF = "model-written SQL is off: start the Inspector with ASSIST_FREE_SQL=true (sql.enabled)"


class AssistUnavailable(Exception):
    """Assist is not configured here, or failed to start."""


# --------------------------------------------------------------------------- runtime
@dataclass
class AssistRuntime:
    """What the routes use; ``app.state.assist``. ``assistant`` is None when the build failed."""

    assistant: Any = None
    """A :class:`de_assist.graph.workflow.Assistant`."""
    error: str | None = None
    closers: list[Callable[[], None]] = field(default_factory=list)

    def require(self) -> Any:
        if self.assistant is None:
            raise AssistUnavailable(self.error or "assist is not configured")
        return self.assistant


def _runtime(request: Request) -> AssistRuntime:
    rt: AssistRuntime | None = getattr(request.app.state, "assist", None)
    if rt is None:
        raise AssistUnavailable("assist is not started")
    return rt


def _assistant(request: Request) -> Any:
    return _runtime(request).require()


def _store(request: Request) -> AnalysisStore:
    store: AnalysisStore = _assistant(request).store
    return store


def triggered_by(caller: str | None) -> TriggeredBy:
    return "ui" if (caller or "").strip().lower() == "ui" else "api"


Assist = Annotated[Any, Depends(_assistant)]
Store = Annotated[AnalysisStore, Depends(_store)]
Caller = Annotated[str | None, Header(alias=CALLER_HEADER)]


def _size(page_size: int) -> int:
    return min(page_size, MAX_PAGE_SIZE)


# --------------------------------------------------------------------------- bodies
class AskBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    question: str = Field(min_length=1, max_length=MAX_QUESTION_CHARS)
    conversation_id: UUID | None = None
    as_of: datetime | None = Field(None, description="Ask about this past time (UTC if no zone).")
    allow_recipe_runs: bool | None = Field(
        None, description="May the agent run a recipe; default analytics.allow_recipe_runs."
    )
    allow_sql: bool | None = Field(
        None,
        description="May the plan fall back to model-written SQL; default sql.enabled (true "
        "while it is off is refused).",
    )


class SqlGenerateBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    question: str = Field(min_length=1, max_length=MAX_QUESTION_CHARS)
    as_of: datetime | None = Field(None, description="Write the query for this past time.")


class SqlRunBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    sql: str = Field(min_length=1, max_length=MAX_SQL_CHARS)
    question: str | None = Field(None, max_length=MAX_QUESTION_CHARS)
    as_of: datetime | None = None


class QueryRunBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    params: dict[str, Any] = Field(default_factory=dict)


class RecipeRunBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    params: dict[str, Any] = Field(default_factory=dict)
    reuse: bool = True


# --------------------------------------------------------------------------- JSON shapes
def as_of_json(result: QueryResult | MartResult) -> dict[str, Any]:
    a = result.as_of
    return {
        "analysed_at": jsonify(a.analysed_at),
        "data_as_of": jsonify(a.data_as_of),
        "business_as_of": jsonify(a.business_as_of),
        "run_ids": list(a.run_ids),
    }


def query_result_json(r: QueryResult) -> dict[str, Any]:
    out = {
        "name": r.name,
        "params": jsonify(r.params),
        "columns": list(r.columns),
        "rows": jsonify(list(r.rows)),
        "row_count": r.row_count,
        "truncated": r.truncated,
        "as_of": as_of_json(r),
        "sql_sha256": r.sql_sha256,
        "missing_sources": list(r.missing_sources),
    }
    if r.generated_sql is not None:  # model-written SQL only: the named queries keep their shape
        out["generated_sql"] = r.generated_sql
    return out


def mart_result_json(r: MartResult) -> dict[str, Any]:
    return {
        "recipe": r.recipe,
        "version": r.version,
        "params": jsonify(r.params),
        "recipe_run_id": r.recipe_run_id,
        "reused": r.reused,
        "mart": r.mart,
        "columns": list(r.columns),
        "rows": jsonify(list(r.rows)),
        "row_count": r.row_count,
        "truncated": r.truncated,
        "as_of": as_of_json(r),
    }


def _bound(value: date | datetime | None, *, end: bool) -> datetime | None:
    """A ``from`` / ``to`` filter as a timestamp: a date covers its whole UTC day, so ``to`` is
    the next midnight (exclusive); a timestamp ``to`` is inclusive."""
    if value is None:
        return None
    if isinstance(value, datetime):
        v = value if value.tzinfo else value.replace(tzinfo=UTC)
        return v + timedelta(microseconds=1) if end else v
    start = datetime.combine(value, time.min, tzinfo=UTC)
    return start + timedelta(days=1) if end else start


# --------------------------------------------------------------------------- routes
router = APIRouter(prefix=PREFIX, dependencies=[Depends(require_api_key)], tags=["assist"])


@router.get("/health")
async def health(request: Request) -> dict[str, Any]:
    """Assist's parts: profile and models, the document index in Qdrant, the store. Always 200;
    ``status`` is ``ok`` only when everything answers."""
    rt: AssistRuntime | None = getattr(request.app.state, "assist", None)
    out: dict[str, Any] = {"status": "unavailable", "version": __version__, "error": None}
    if rt is None or rt.assistant is None:
        out["error"] = rt.error if rt else "assist is not started"
        return out
    a = rt.assistant
    cfg = a.config
    out.update(
        profile=cfg.profile,
        llm={"provider": cfg.llm.provider, "model": cfg.llm.model, "configured": True},
        planner=a.planner_name,
        embedding={"provider": cfg.embedding.provider, "model": cfg.embedding.model},
        config_hash=cfg.config_hash(),
        sql=_sql_health(a),
    )
    healthy = True
    if a.doc_index is None:
        out["qdrant"] = {"status": "off", "location": cfg.qdrant.location}
        out["index"] = None
    else:
        try:
            stats = await a.doc_index.stats()
            out["qdrant"] = {"status": "ok", "location": cfg.qdrant.location}
            out["index"] = jsonify(stats)
        except Exception as exc:  # health reports, never raises
            healthy = False
            out["qdrant"] = {
                "status": "error",
                "location": cfg.qdrant.location,
                "error": f"{type(exc).__name__}: {exc}",
            }
            out["index"] = None
    try:
        ok = await run_in_threadpool(a.store.ping)
        out["store"] = "ok" if ok else "not migrated"
        healthy = healthy and ok
    except Exception as exc:
        log.warning("assist health: store unavailable: %s", exc)
        out["store"] = "error"
        healthy = False
    out["status"] = "ok" if healthy else "degraded"
    return out


def _sql_health(a: Any) -> dict[str, Any]:
    cfg = a.config.sql
    out: dict[str, Any] = {"enabled": bool(getattr(a, "sql_available", False))}
    if out["enabled"]:
        out.update(
            model=a.sql_writer.model_name,
            prompt_version=cfg.prompt_version,
            limit=cfg.limit,
            allow=list(cfg.allow),
        )
    return out


@router.post("/ask")
async def ask(a: Assist, body: AskBody) -> dict[str, Any]:
    """Answer one question; the stored analysis with its sources and trace."""
    if not body.question.strip():
        raise BadRequest("question: the question is empty")
    if body.allow_sql and not getattr(a, "sql_available", False):
        raise BadRequest(f"allow_sql: {SQL_OFF}")
    record = await a.ask(
        body.question,
        conversation_id=None if body.conversation_id is None else str(body.conversation_id),
        as_of=body.as_of,
        allow_recipe_runs=body.allow_recipe_runs,
        allow_sql=body.allow_sql,
    )
    out: dict[str, Any] = record.as_dict()
    return out


@router.get("/analyses")
def list_analyses(
    store: Store,
    q: str | None = None,
    status: str | None = None,
    pipeline_id: str | None = None,
    run_id: int | None = None,
    date_from: Annotated[date | datetime | None, Query(alias="from")] = None,
    date_to: Annotated[date | datetime | None, Query(alias="to")] = None,
    page: PageNo = 1,
    page_size: PageSize = 50,
) -> dict[str, Any]:
    """Stored analyses, newest first. ``q`` searches the question; ``pipeline_id`` matches
    analyses whose sources were read for that pipeline or whose question names it; ``run_id``
    those citing that ``ctl.run``; ``from`` / ``to`` bound ``analysed_at`` (a date covers its
    whole UTC day)."""
    filters = AnalysisFilters(
        q=q,
        status=status,
        pipeline_id=pipeline_id,
        run_id=run_id,
        analysed_from=_bound(date_from, end=False),
        analysed_before=_bound(date_to, end=True),
    )
    return store.list_analyses(filters, page=page, page_size=_size(page_size))


@router.get("/analyses/{analysis_id}")
def get_analysis(store: Store, analysis_id: str) -> dict[str, Any]:
    return store.get(analysis_id).as_dict()


@router.post("/analyses/{analysis_id}/rerun")
async def rerun_analysis(a: Assist, analysis_id: str) -> dict[str, Any]:
    record = await a.rerun(analysis_id)
    out: dict[str, Any] = record.as_dict()
    return out


@router.get("/analyses/{analysis_id}/compare/{other_id}")
def compare_analyses(store: Store, analysis_id: str, other_id: str) -> dict[str, Any]:
    return store.compare(analysis_id, other_id)


@router.get("/conversations/{conversation_id}")
def get_conversation(store: Store, conversation_id: str) -> dict[str, Any]:
    return store.conversation(conversation_id)


@router.get("/queries")
def list_queries(a: Assist) -> dict[str, Any]:
    return {
        "items": [
            {
                "name": s.name,
                "description": s.description,
                "grain": s.grain,
                "columns": list(s.columns),
                "sources": list(s.sources),
                "params_schema": jsonify(s.params_schema),
            }
            for s in a.query_runner.catalog()
        ]
    }


@router.post("/queries/{name}/run")
def run_query(
    a: Assist, name: str, body: Annotated[QueryRunBody | None, Body()] = None
) -> dict[str, Any]:
    """The raw numbers of one named query: no planner, no LLM."""
    params = body.params if body is not None else {}
    return query_result_json(a.query_runner.run(name, params))


@router.get("/recipes")
def list_recipes(store: Store) -> dict[str, Any]:
    return {"items": store.recipes()}


@router.post("/recipes/{name}/run")
def run_recipe(
    a: Assist,
    name: str,
    caller: Caller = None,
    body: Annotated[RecipeRunBody | None, Body()] = None,
) -> dict[str, Any]:
    """Run (or reuse) one recipe; ``triggered_by`` is ``ui`` with ``X-Assist-Caller: ui``."""
    b = body or RecipeRunBody()
    result = a.recipe_runner.run(name, b.params, triggered_by=triggered_by(caller), reuse=b.reuse)
    return mart_result_json(result)


@router.get("/recipes/{name}/runs")
def list_recipe_runs(
    store: Store, name: str, page: PageNo = 1, page_size: PageSize = 50
) -> dict[str, Any]:
    return store.recipe_runs(name, page=page, page_size=_size(page_size))


@router.get("/marts/{recipe}")
def get_mart(
    store: Store,
    recipe: str,
    recipe_run_id: int | None = None,
    page: PageNo = 1,
    page_size: PageSize = 50,
) -> dict[str, Any]:
    """Rows of one recipe run (default: the newest succeeded run), with the run itself."""
    return store.mart_page(recipe, recipe_run_id, page=page, page_size=_size(page_size))


# --------------------------------------------------------------------------- model-written SQL
def _sql(request: Request) -> Any:
    """The assistant, when model-written SQL is on; 404 with the reason when it is off."""
    a = _assistant(request)
    if not getattr(a, "sql_available", False):
        raise NotFound(SQL_OFF)
    return a


SqlAssist = Annotated[Any, Depends(_sql)]


def _db_error(exc: psycopg.Error) -> BadRequest:
    """The database refused the statement (an unknown column, the statement timeout, ...): a
    caller's mistake, said in the database's words."""
    if isinstance(exc, psycopg.errors.QueryCanceled):
        return BadRequest("database: the query took longer than the statement timeout")
    first = (str(exc).strip().splitlines() or [type(exc).__name__])[0]
    return BadRequest(f"database: {type(exc).__name__}: {first}")


@router.get("/sql/schema")
def sql_schema(a: SqlAssist, refresh: bool = False) -> dict[str, Any]:
    """What model-written SQL may read: tables, columns, descriptions, PII, keys, joins."""
    out: dict[str, Any] = a.sql_runner.schema(refresh=refresh).as_dict()
    return out


@router.post("/sql/generate")
async def sql_generate(a: SqlAssist, body: SqlGenerateBody) -> dict[str, Any]:
    """Ask the SQL model for a query and check it (repairing a rejection); nothing runs."""
    from de_assist.sql.generate import write_and_run

    if not body.question.strip():
        raise BadRequest("question: the question is empty")
    outcome = await write_and_run(
        " ".join(body.question.split()),
        writer=a.sql_writer,
        runner=a.sql_runner,
        as_of=body.as_of,
        run=False,
    )
    if outcome.failure == "model":
        raise BadRequest(f"the SQL model failed: {outcome.error}")
    last = outcome.attempts[-1] if outcome.attempts else None
    sql = last.sql if last else ""
    check = await run_in_threadpool(a.sql_runner.check, sql) if sql else None
    return {
        "question": outcome.question,
        "sql": check.sql if check is not None and check.sql else sql,
        "explanation": last.explanation if last else "",
        "valid": bool(check and check.ok),
        "problems": list(check.problems) if check is not None else [outcome.reason],
        "tables": list(check.tables) if check is not None else [],
        "attempts": [x.as_dict() for x in outcome.attempts],
        "model": outcome.model,
        "prompt_version": outcome.prompt_version,
    }


@router.post("/sql/run")
def sql_run(a: SqlAssist, body: SqlRunBody) -> dict[str, Any]:
    """Run SQL (a model's, or edited by hand) through the same checks and read-only path."""
    try:
        result = a.sql_runner.run(body.sql, question=body.question, as_of=body.as_of)
    except SqlRejected:
        raise
    except psycopg.OperationalError as exc:
        if isinstance(exc, psycopg.errors.QueryCanceled):
            raise _db_error(exc) from exc
        raise
    except psycopg.Error as exc:
        raise _db_error(exc) from exc
    return query_result_json(result)


# --------------------------------------------------------------------------- installing
def _handlers(app: FastAPI) -> None:
    """Map assist's errors onto the Inspector's envelope (the Inspector's own handlers cover
    ``InspectError`` (NotFound, BadRequest), validation errors and database errors)."""

    @app.exception_handler(AssistUnavailable)
    def _unavailable(_: Request, exc: AssistUnavailable) -> JSONResponse:
        return error_response("UNAVAILABLE", str(exc), 503)

    @app.exception_handler(UnknownQuery)
    def _unknown_query(_: Request, exc: UnknownQuery) -> JSONResponse:
        return error_response("NOT_FOUND", str(exc))

    @app.exception_handler(QueryParamsError)
    def _query_params(_: Request, exc: QueryParamsError) -> JSONResponse:
        return error_response("BAD_REQUEST", str(exc))

    @app.exception_handler(SqlRejected)
    def _sql_rejected(_: Request, exc: SqlRejected) -> JSONResponse:
        return error_response("BAD_REQUEST", f"rejected: {exc}")

    @app.exception_handler(UnknownRecipe)
    def _unknown_recipe(_: Request, exc: UnknownRecipe) -> JSONResponse:
        return error_response("NOT_FOUND", str(exc))

    @app.exception_handler(RecipeParamsError)
    def _recipe_params(_: Request, exc: RecipeParamsError) -> JSONResponse:
        return error_response("BAD_REQUEST", str(exc))

    @app.exception_handler(RecipeError)
    def _recipe_failed(_: Request, exc: RecipeError) -> JSONResponse:
        return error_response("RECIPE_FAILED", str(exc), 500)


AssistantFactory = Callable[[FastAPI], Any]


def default_factory(app: FastAPI) -> Any:
    """The Assistant for this app from the environment: the config profile (``ASSIST_PROFILE``,
    ``ASSIST_CONFIG``), queries over the Inspector's read-only pool, the store and recipe runs
    over a pool on ``ASSIST_DSN``. Registers the pool's close on the runtime."""
    from psycopg_pool import ConnectionPool

    from de_assist.analytics.runner import CatalogRecipeRunner
    from de_assist.config import load_config
    from de_assist.data.executor import CatalogQueryRunner
    from de_assist.graph.workflow import build_assistant
    from de_assist.settings import AssistSettings

    inspect_settings = app.state.settings
    read_pool = app.state.pool
    if read_pool is None:
        raise DbUnavailable("no database configured: set INSPECT_DSN or E1BANK_DSN")
    settings = AssistSettings.from_env()
    if not settings.write_dsn:
        raise AssistUnavailable("set ASSIST_DSN (the role that writes assist.* and analytics.*)")
    config = load_config(settings=settings)
    write_pool: ConnectionPool[Any] = ConnectionPool(
        settings.write_dsn,
        min_size=1,
        max_size=4,
        open=False,
        kwargs={"autocommit": True, "application_name": "de_assist.api"},
        name="assist",
    )
    write_pool.open(wait=False)
    try:
        query_runner = CatalogQueryRunner(pool=read_pool, show_pii=inspect_settings.show_pii)
        assistant = build_assistant(
            config,
            settings,
            query_runner=query_runner,
            recipe_runner=CatalogRecipeRunner(
                query_runner, settings.write_dsn, row_cap=config.answer.store_rows
            ),
            store=AnalysisStore(pool=write_pool),
        )
    except Exception:
        write_pool.close()
        raise
    app.state.assist_closers = [write_pool.close]
    return assistant


def install(
    app: FastAPI,
    *,
    assistant: Any = None,
    factory: AssistantFactory | None = None,
) -> None:
    """Add the assist routes and error handlers to the Inspector app.

    ``assistant`` given (tests): used as is. Otherwise the app's lifespan builds one with
    ``factory`` (default :func:`default_factory`) after the Inspector's own startup, so the
    read-only pool exists; a failed build is logged and reported by every route as 503.
    """
    app.include_router(router)
    _handlers(app)
    if assistant is not None:
        app.state.assist = AssistRuntime(assistant=assistant)
        return
    app.state.assist = AssistRuntime(error="assist is starting")
    build = factory or default_factory
    inner = app.router.lifespan_context

    @asynccontextmanager
    async def lifespan(the_app: FastAPI) -> AsyncIterator[Any]:
        async with inner(the_app) as state:
            runtime = AssistRuntime()
            try:
                runtime.assistant = build(the_app)
                runtime.closers = list(getattr(the_app.state, "assist_closers", []))
            except Exception as exc:
                log.exception("assist could not start")
                runtime.error = f"assist could not start: {type(exc).__name__}: {exc}"
            the_app.state.assist = runtime
            try:
                yield state
            finally:
                for close in runtime.closers:
                    close()

    app.router.lifespan_context = lifespan
