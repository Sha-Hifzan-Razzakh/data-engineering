# mypy: disallow-untyped-decorators=False
"""HTTP routes. Thin: validate input, call a service, map errors to status codes."""

from __future__ import annotations

import datetime as dt
from collections.abc import Iterator
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from fastapi.responses import JSONResponse

from e1.serving.api.auth import get_principal, get_settings
from e1.serving.api.db import ConnectionPool, DictConnection, read_only_transaction
from e1.serving.api.repositories import AccountRepository, SegmentRepository
from e1.serving.api.schemas import Balance, SegmentReport, TransactionPage
from e1.serving.api.services import (
    AccountService,
    BadCursor,
    NotFound,
    Principal,
    SegmentService,
)
from e1.serving.api.settings import Settings

router = APIRouter()


def get_connection(
    request: Request, settings: Annotated[Settings, Depends(get_settings)]
) -> Iterator[DictConnection]:
    pool: ConnectionPool = request.app.state.pool
    with read_only_transaction(pool, settings.statement_timeout_ms) as conn:
        yield conn


def get_account_service(
    conn: Annotated[DictConnection, Depends(get_connection)],
    settings: Annotated[Settings, Depends(get_settings)],
) -> AccountService:
    return AccountService(AccountRepository(conn), settings.salt_value(), settings.max_page_size)


def get_segment_service(
    conn: Annotated[DictConnection, Depends(get_connection)],
) -> SegmentService:
    return SegmentService(SegmentRepository(conn))


Who = Annotated[Principal, Depends(get_principal)]


@router.get("/health", tags=["ops"])
def health(conn: Annotated[DictConnection, Depends(get_connection)]) -> dict[str, str]:
    conn.execute("SELECT 1")
    return {"status": "ok"}


@router.get("/accounts/{account_sk}/balance", response_model=Balance, tags=["accounts"])
def account_balance(
    account_sk: int,
    who: Who,
    service: Annotated[AccountService, Depends(get_account_service)],
) -> Balance:
    try:
        return service.balance(account_sk, who)
    except NotFound as exc:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "account not found") from exc


@router.get(
    "/accounts/{account_sk}/transactions", response_model=TransactionPage, tags=["accounts"]
)
def account_transactions(
    account_sk: int,
    who: Who,
    service: Annotated[AccountService, Depends(get_account_service)],
    limit: Annotated[int | None, Query(ge=1, description="capped at the max page size")] = None,
    cursor: Annotated[str | None, Query(description="next_cursor from the previous page")] = None,
) -> TransactionPage:
    try:
        return service.transactions(account_sk, who, limit, cursor)
    except NotFound as exc:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "account not found") from exc
    except BadCursor as exc:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, str(exc)) from exc


@router.get("/segments", response_model=SegmentReport, tags=["segments"])
def segments(
    who: Who,
    service: Annotated[SegmentService, Depends(get_segment_service)],
    month: Annotated[dt.date | None, Query(description="first day of month")] = None,
    region: str | None = None,
) -> SegmentReport:
    return service.report(who, month, region)


@router.get("/complaints/summary", tags=["complaints"])
def complaints_summary(who: Who) -> JSONResponse:
    """Placeholder until P2 gold (fact_complaint, agg_complaint_month) lands."""
    return JSONResponse(
        status_code=status.HTTP_501_NOT_IMPLEMENTED,
        content={"detail": "complaints summary arrives with P2 gold (E1-PR-16)"},
    )
