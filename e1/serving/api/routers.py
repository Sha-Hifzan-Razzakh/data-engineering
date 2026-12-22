# mypy: disallow-untyped-decorators=False
"""HTTP routes. Thin: validate input, call a service, map errors to status codes."""

from __future__ import annotations

import datetime as dt
from collections.abc import Iterator
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status

from e1.serving.api.auth import get_principal, get_settings
from e1.serving.api.db import ConnectionPool, DictConnection, read_only_transaction
from e1.serving.api.repositories import (
    AccountRepository,
    ComplaintRepository,
    SegmentRepository,
)
from e1.serving.api.schemas import Balance, ComplaintSummary, SegmentReport, TransactionPage
from e1.serving.api.services import (
    AccountService,
    BadCursor,
    ComplaintService,
    NotBuilt,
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


def get_complaint_service(
    conn: Annotated[DictConnection, Depends(get_connection)],
) -> ComplaintService:
    return ComplaintService(ComplaintRepository(conn))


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


@router.get("/complaints/summary", response_model=ComplaintSummary, tags=["complaints"])
def complaints_summary(
    who: Who,
    service: Annotated[ComplaintService, Depends(get_complaint_service)],
    month: Annotated[
        dt.date | None, Query(description="any day of the month; default the latest month")
    ] = None,
    product: Annotated[str | None, Query(description="one CFPB product, e.g. Mortgage")] = None,
) -> ComplaintSummary:
    """CFPB complaints received in one month, in total and by product (P2 gold)."""
    try:
        return service.summary(month, product)
    except NotBuilt as exc:
        raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, str(exc)) from exc
