"""Build source adapters from validated config (``source.http`` / ``source.bulk`` merged
with each entity's overrides on :class:`~de_core.config.models.ResolvedEntity`)."""

from __future__ import annotations

import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any

import httpx

from de_core.config.models import BulkFile, HttpAuth, HttpEndpoint, HttpPagination
from de_core.errors import ConfigError
from de_core.extract.fields import renamer
from de_core.extract.file_zip import ZipCsvSource
from de_core.extract.http_json import (
    ApiKeyAuth,
    BearerAuth,
    CursorPaginator,
    DateSlicing,
    HttpJsonSource,
    OAuthClientCredentials,
    OffsetPaginator,
    Page,
    PageNumberPaginator,
    PageRequest,
    Paginator,
    RateLimiter,
)


@dataclass(frozen=True)
class SinglePage(Paginator):
    """No pagination: one request per slice."""

    def first(self, params: Mapping[str, Any]) -> PageRequest:
        return PageRequest(dict(params), 1)

    def next(self, page: Page) -> PageRequest | None:
        return None


def build_auth(auth: HttpAuth | None) -> httpx.Auth | None:
    """The httpx auth object for ``auth`` (``None`` for no auth)."""
    if auth is None or auth.kind == "none":
        return None
    if auth.kind == "api_key":
        assert auth.value is not None
        return ApiKeyAuth(auth.value, name=auth.name, location=auth.location)
    if auth.kind == "bearer":
        assert auth.token is not None
        return BearerAuth(auth.token)
    assert auth.token_url and auth.client_id and auth.client_secret
    return OAuthClientCredentials(auth.token_url, auth.client_id, auth.client_secret, auth.scope)


def build_paginator(p: HttpPagination | None) -> Paginator:
    """The paginator for ``p`` (single page when unset)."""
    if p is None or p.strategy == "none":
        return SinglePage()
    if p.strategy == "offset":
        return OffsetPaginator(p.page_size, p.offset_param, p.limit_param)
    if p.strategy == "page_number":
        return PageNumberPaginator(p.page_size, p.page_param, p.size_param, p.start)
    assert p.next_path is not None
    return CursorPaginator(p.next_path, p.cursor_param)


def _as_date(value: date | datetime) -> date:
    return value.date() if isinstance(value, datetime) else value


def build_http_source(
    endpoint: HttpEndpoint,
    *,
    interval: tuple[date | datetime, date | datetime] | None = None,
    transport: httpx.BaseTransport | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> HttpJsonSource:
    """An :class:`HttpJsonSource` for a merged endpoint, sliced over ``interval`` if configured.

    With ``date_slicing.rolling_days`` the window is the ``rolling_days`` before the interval
    end (late changes are re-read); otherwise it is the interval itself.
    """
    if not endpoint.base_url or not endpoint.endpoint:
        raise ConfigError("an http endpoint needs base_url and endpoint")
    slicing = None
    ds = endpoint.date_slicing
    if ds is not None:
        if interval is None:
            raise ConfigError(f"{endpoint.endpoint}: date slicing needs a data interval")
        end = _as_date(interval[1])
        start = end - timedelta(days=ds.rolling_days) if ds.rolling_days else _as_date(interval[0])
        slicing = DateSlicing(
            start=start,
            end=end,
            step=ds.step,
            from_param=ds.from_param,
            to_param=ds.to_param,
            overlap=ds.overlap,
            fmt=ds.fmt,
        )
    limiter = (
        RateLimiter(endpoint.rate_limit.per_second, endpoint.rate_limit.burst)
        if endpoint.rate_limit
        else None
    )
    return HttpJsonSource(
        base_url=endpoint.base_url,
        endpoint=endpoint.endpoint,
        paginator=build_paginator(endpoint.pagination),
        params=dict(endpoint.params),
        records_path=endpoint.records_path,
        record_path=endpoint.record_path,
        total_path=endpoint.total_path,
        response_format=endpoint.response_format or "json",
        auth=build_auth(endpoint.auth),
        headers=dict(endpoint.headers),
        timeout=endpoint.timeout or 30.0,
        rate_limiter=limiter,
        concurrency=endpoint.concurrency or 1,
        date_slicing=slicing,
        dedup_keys=tuple(endpoint.dedup_keys),
        transport=transport,
        sleep=sleep,
        record_transform=renamer(endpoint.field_map),
    )


def build_bulk_source(
    bulk: BulkFile, *, transport: httpx.BaseTransport | None = None
) -> ZipCsvSource:
    """A :class:`ZipCsvSource` for a merged bulk-file config."""
    if (bulk.url is None) == (bulk.path is None):
        raise ConfigError("a bulk file needs exactly one of url or path")
    return ZipCsvSource(
        url=bulk.url,
        path=bulk.path,
        member=bulk.member,
        encoding=bulk.encoding,
        delimiter=bulk.delimiter,
        transport=transport,
        record_transform=renamer(bulk.field_map),
    )
