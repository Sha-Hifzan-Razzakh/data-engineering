# mypy: disallow-untyped-decorators=False
"""Application factory: ``uvicorn --factory e1.serving.api.app:create_app``."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from e1.serving.api.db import ConnectionPool
from e1.serving.api.routers import router
from e1.serving.api.settings import Settings


def create_app(settings: Settings | None = None) -> FastAPI:
    cfg = settings or Settings.from_env()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        app.state.pool = ConnectionPool(cfg.dsn.get_secret_value(), cfg.pool_size)
        try:
            yield
        finally:
            app.state.pool.close()

    app = FastAPI(
        title="E1 gold API",
        version="0.1.0",
        description="Read-only access to Epic 1 gold with role-based masking and region scope.",
        lifespan=lifespan,
    )
    app.state.settings = cfg
    app.include_router(router)
    return app
