"""The inspector HTTP API: FastAPI app over the read model, all GET, under ``/api/v1/inspect``.

* One pooled connection per request (``psycopg_pool``), inside a read-only transaction with a
  10 s statement timeout (:func:`de_core.inspect.db.read_only`).
* Errors: ``{"error": {"code", "message"}}`` with 400 ``BAD_REQUEST``, 401 ``UNAUTHORIZED``,
  404 ``NOT_FOUND`` and 503 ``DB_UNAVAILABLE``.
* ``INSPECT_API_KEY`` set: every ``/api`` call needs header ``X-API-Key``.
* ``page_size`` above 200 is capped at 200.
* The built app (``inspector/dist``) is served at ``/inspect`` when the folder exists; ``/``
  then redirects there. CORS is off unless ``INSPECT_CORS_ORIGINS`` lists origins.

Run it with ``de-inspect serve`` (see :mod:`de_core.inspect.cli`).
"""

from __future__ import annotations

import hmac
import logging
import os
from collections.abc import Callable, Iterator
from contextlib import asynccontextmanager
from datetime import date, datetime
from typing import Annotated, Any, TypeVar

import psycopg
from fastapi import APIRouter, Depends, FastAPI, Header, Path, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, RedirectResponse, Response
from fastapi.staticfiles import StaticFiles
from psycopg_pool import ConnectionPool, PoolTimeout
from starlette.exceptions import HTTPException as StarletteHTTPException

from de_core import __version__
from de_core.inspect import (
    backfills,
    entities,
    overview,
    pipelines,
    quarantine,
    rows,
    runs,
    schedules,
)
from de_core.inspect import models as m
from de_core.inspect.db import APPLICATION_NAME, read_only
from de_core.inspect.errors import InspectError
from de_core.inspect.settings import Settings

log = logging.getLogger(__name__)

PREFIX = "/api/v1/inspect"
MAX_PAGE_SIZE = 200
POOL_TIMEOUT = 5.0

T = TypeVar("T")


class DbUnavailable(Exception):
    """No database configured, or no connection could be had."""


_STATUS = {
    "BAD_REQUEST": 400,
    "UNAUTHORIZED": 401,
    "NOT_FOUND": 404,
    "DB_UNAVAILABLE": 503,
}
_CODES = {400: "BAD_REQUEST", 401: "UNAUTHORIZED", 404: "NOT_FOUND", 503: "DB_UNAVAILABLE"}


def error(code: str, message: str, status: int | None = None) -> JSONResponse:
    return JSONResponse(
        {"error": {"code": code, "message": message}}, status_code=status or _STATUS[code]
    )


# --- dependencies -----------------------------------------------------------------------------


def _settings(request: Request) -> Settings:
    settings: Settings = request.app.state.settings
    return settings


def _pool(request: Request) -> ConnectionPool[Any]:
    pool: ConnectionPool[Any] | None = request.app.state.pool
    if pool is None:
        raise DbUnavailable("no database configured: set INSPECT_DSN or E1BANK_DSN")
    return pool


def get_conn(request: Request) -> Iterator[psycopg.Connection[Any]]:
    """One pooled connection for the request, inside a read-only transaction."""
    pool = _pool(request)
    try:
        conn = pool.getconn(timeout=POOL_TIMEOUT)
    except PoolTimeout as exc:
        raise DbUnavailable(f"database unavailable: {exc}") from exc
    try:
        with read_only(conn):
            yield conn
    finally:
        pool.putconn(conn)


def require_api_key(request: Request, x_api_key: Annotated[str | None, Header()] = None) -> None:
    expected = _settings(request).api_key
    if expected is None:
        return
    if x_api_key is None or not hmac.compare_digest(x_api_key.encode(), expected.encode()):
        raise StarletteHTTPException(401, "missing or wrong X-API-Key")


Conn = Annotated[psycopg.Connection[Any], Depends(get_conn)]
Cfg = Annotated[Settings, Depends(_settings)]
PageNo = Annotated[int, Query(ge=1, description="1-based page")]
PageSize = Annotated[int, Query(ge=1, description="rows per page (capped at 200)")]


def _size(page_size: int) -> int:
    return min(page_size, MAX_PAGE_SIZE)


def _filters(
    pipeline_id: str | None,
    status: str | None,
    mode: str | None,
    date_from: date | datetime | None,
    date_to: date | datetime | None,
    has_breach: bool | None,
) -> runs.RunFilters:
    return runs.RunFilters(pipeline_id, status, mode, date_from, date_to, has_breach)


# --- routes -----------------------------------------------------------------------------------

router = APIRouter(prefix=PREFIX, dependencies=[Depends(require_api_key)])


def _health(request: Request) -> dict[str, Any]:
    state = "error"
    pool: ConnectionPool[Any] | None = request.app.state.pool
    if pool is not None:
        try:
            with pool.connection(timeout=2.0) as conn:
                conn.execute("SELECT 1")
            state = "ok"
        except Exception as exc:  # health reports, never raises
            log.warning("health check: database unavailable: %s", exc)
    return {"status": "ok", "db": state, "version": __version__}


@router.get("/health", response_model=m.Health)
def health(request: Request) -> dict[str, Any]:
    return _health(request)


@router.get("/overview", response_model=m.Overview)
def get_overview(
    conn: Conn, settings: Cfg, days: Annotated[int, Query(ge=1, le=366)] = 7
) -> dict[str, Any]:
    return overview.overview(conn, settings.repo_root, days)


@router.get("/pipelines", response_model=m.PipelineList)
def get_pipelines(conn: Conn, settings: Cfg) -> dict[str, Any]:
    return pipelines.list_pipelines(conn, settings.repo_root)


@router.get("/pipelines/{pipeline_id}", response_model=m.PipelineDetail)
def get_pipeline(conn: Conn, settings: Cfg, pipeline_id: str) -> dict[str, Any]:
    return pipelines.pipeline_detail(conn, settings.repo_root, pipeline_id)


@router.get("/pipelines/{pipeline_id}/runs", response_model=m.RunPage)
def get_pipeline_runs(
    conn: Conn,
    pipeline_id: str,
    status: str | None = None,
    mode: str | None = None,
    date_from: date | datetime | None = None,
    date_to: date | datetime | None = None,
    has_breach: bool | None = None,
    page: PageNo = 1,
    page_size: PageSize = 50,
) -> dict[str, Any]:
    f = _filters(pipeline_id, status, mode, date_from, date_to, has_breach)
    return runs.list_runs(conn, f, page=page, page_size=_size(page_size))


@router.get("/pipelines/{pipeline_id}/entities/{entity}", response_model=m.EntityDetail)
def get_entity(conn: Conn, settings: Cfg, pipeline_id: str, entity: str) -> dict[str, Any]:
    return entities.entity_detail(conn, settings.repo_root, pipeline_id, entity)


@router.get("/runs", response_model=m.RunPage)
def get_runs(
    conn: Conn,
    pipeline_id: str | None = None,
    status: str | None = None,
    mode: str | None = None,
    date_from: date | datetime | None = None,
    date_to: date | datetime | None = None,
    has_breach: bool | None = None,
    page: PageNo = 1,
    page_size: PageSize = 50,
) -> dict[str, Any]:
    f = _filters(pipeline_id, status, mode, date_from, date_to, has_breach)
    return runs.list_runs(conn, f, page=page, page_size=_size(page_size))


@router.get(
    "/runs.csv",
    response_class=Response,
    responses={200: {"content": {"text/csv": {}}, "description": "RunRows as CSV"}},
)
def get_runs_csv(
    conn: Conn,
    pipeline_id: str | None = None,
    status: str | None = None,
    mode: str | None = None,
    date_from: date | datetime | None = None,
    date_to: date | datetime | None = None,
    has_breach: bool | None = None,
) -> Response:
    f = _filters(pipeline_id, status, mode, date_from, date_to, has_breach)
    text = runs.to_csv(runs.runs_csv_rows(conn, f))
    return Response(
        text,
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": 'attachment; filename="runs.csv"'},
    )


@router.get("/runs/{run_id}", response_model=m.RunReport)
def get_run(conn: Conn, run_id: Annotated[int, Path()]) -> dict[str, Any]:
    return runs.run_report(conn, run_id)


@router.get("/runs/{run_id}/rows", response_model=m.RowsPage)
def get_run_rows(
    conn: Conn,
    settings: Cfg,
    run_id: int,
    entity: str,
    layer: str = "bronze",
    page: PageNo = 1,
    page_size: PageSize = 50,
) -> dict[str, Any]:
    return rows.run_rows(
        conn,
        run_id,
        entity=entity,
        layer=layer,
        page=page,
        page_size=_size(page_size),
        show_pii=settings.show_pii,
    )


@router.get("/entities/{pipeline_id}/{entity}/rows", response_model=m.RowsPage)
def get_entity_rows(
    conn: Conn,
    settings: Cfg,
    pipeline_id: str,
    entity: str,
    layer: str = "silver",
    page: PageNo = 1,
    page_size: PageSize = 50,
) -> dict[str, Any]:
    return rows.entity_rows(
        conn,
        pipeline_id,
        entity,
        layer=layer,
        page=page,
        page_size=_size(page_size),
        show_pii=settings.show_pii,
    )


@router.get("/quarantine", response_model=m.QuarantinePage)
def get_quarantine(
    conn: Conn,
    settings: Cfg,
    pipeline_id: str | None = None,
    entity: str | None = None,
    rule_id: str | None = None,
    status: str = "all",
    page: PageNo = 1,
    page_size: PageSize = 50,
) -> dict[str, Any]:
    return quarantine.list_quarantine(
        conn,
        pipeline_id=pipeline_id,
        entity=entity,
        rule_id=rule_id,
        status=status,
        page=page,
        page_size=_size(page_size),
        show_pii=settings.show_pii,
    )


@router.get("/quarantine/summary", response_model=m.QuarantineSummary)
def get_quarantine_summary(
    conn: Conn, pipeline_id: str | None = None, entity: str | None = None
) -> dict[str, Any]:
    return quarantine.quarantine_summary(conn, pipeline_id, entity)


@router.get("/backfills", response_model=m.BackfillList)
def get_backfills(conn: Conn) -> dict[str, Any]:
    return backfills.list_backfills(conn)


@router.get("/backfills/{backfill_id}", response_model=m.BackfillDetail)
def get_backfill(conn: Conn, backfill_id: int) -> dict[str, Any]:
    return backfills.backfill_detail(conn, backfill_id)


@router.get("/schedules", response_model=m.ScheduleList)
def get_schedules(settings: Cfg) -> dict[str, Any]:
    return schedules.list_schedules(settings.repo_root)


# --- the app ----------------------------------------------------------------------------------


def _handlers(app: FastAPI) -> None:
    @app.exception_handler(InspectError)
    def _inspect(_: Request, exc: InspectError) -> JSONResponse:
        return error(exc.code, str(exc))

    @app.exception_handler(DbUnavailable)
    def _db(_: Request, exc: DbUnavailable) -> JSONResponse:
        return error("DB_UNAVAILABLE", str(exc))

    @app.exception_handler(psycopg.OperationalError)
    def _operational(_: Request, exc: psycopg.OperationalError) -> JSONResponse:
        log.warning("database error: %s", exc)
        if isinstance(exc, psycopg.errors.QueryCanceled):
            return error("DB_UNAVAILABLE", "the query took longer than the statement timeout")
        return error("DB_UNAVAILABLE", "database unavailable")

    @app.exception_handler(RequestValidationError)
    def _validation(_: Request, exc: RequestValidationError) -> JSONResponse:
        parts = []
        for e in exc.errors():
            where = ".".join(str(p) for p in e.get("loc", ()) if p not in ("query", "path"))
            parts.append(f"{where}: {e.get('msg')}" if where else str(e.get("msg")))
        return error("BAD_REQUEST", "; ".join(parts) or "invalid request")

    @app.exception_handler(StarletteHTTPException)
    def _http(_: Request, exc: StarletteHTTPException) -> JSONResponse:
        code = _CODES.get(exc.status_code, "BAD_REQUEST")
        return error(code, str(exc.detail), exc.status_code)


def _mount_assist(app: FastAPI) -> None:
    """``/api/v1/assist`` (docs/assist/SPEC.md section 10), only when ``ASSIST_ENABLED`` is true
    and the ``assist`` extra is installed; otherwise the Inspector is unchanged."""
    if os.environ.get("ASSIST_ENABLED", "").strip().lower() not in ("1", "true", "yes", "on"):
        return
    try:
        import de_assist.api as assist_api
    except ImportError as exc:
        log.warning("ASSIST_ENABLED is set but de_assist cannot be imported: %s", exc)
        return
    assist_api.install(app)


def create_app(
    settings: Settings | None = None,
    *,
    pool_factory: Callable[[str], ConnectionPool[Any]] | None = None,
) -> FastAPI:
    """The inspector app; ``settings`` default to :meth:`Settings.from_env`."""
    cfg = settings or Settings.from_env()

    def make_pool(dsn: str) -> ConnectionPool[Any]:
        return ConnectionPool(
            dsn,
            min_size=1,
            max_size=8,
            open=False,
            kwargs={"autocommit": True, "application_name": APPLICATION_NAME},
            name="inspect",
        )

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> Any:
        pool = (pool_factory or make_pool)(cfg.dsn) if cfg.dsn else None
        if pool is not None:
            pool.open(wait=False)
        app.state.pool = pool
        try:
            yield
        finally:
            if pool is not None:
                pool.close()

    app = FastAPI(
        title="Pipeline Inspector",
        version=__version__,
        description="Read-only view of E1 pipelines, runs, entities and data.",
        lifespan=lifespan,
    )
    app.state.settings = cfg
    app.state.pool = None
    _handlers(app)
    if cfg.cors_origins:
        app.add_middleware(
            CORSMiddleware,
            allow_origins=list(cfg.cors_origins),
            allow_methods=["GET"],
            allow_headers=["X-API-Key"],
        )
    app.include_router(router)
    _mount_assist(app)

    @app.get("/health", response_model=m.Health, include_in_schema=False)
    def root_health(request: Request) -> dict[str, Any]:
        return _health(request)

    dist = cfg.repo_root / "inspector" / "dist"
    if dist.is_dir():

        @app.get("/", include_in_schema=False)
        def root() -> RedirectResponse:
            return RedirectResponse("/inspect/")

        app.mount("/inspect", StaticFiles(directory=dist, html=True), name="inspect")
    return app
