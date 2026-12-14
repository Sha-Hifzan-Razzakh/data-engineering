"""Paginated REST API source (JSON or CSV responses) with retries, auth and rate limits.

One ``HttpJsonSource`` describes one endpoint. ``read()`` streams records page by page:
pages are fetched sequentially, or in a bounded thread pool once the API has reported its
total. Every HTTP call is retried on 429/5xx (honouring ``Retry-After``) through
``de_core.errors.retry``, other 4xx fail at once, and each call is recorded as a
``CallLog`` for ``ctl.api_extract``.
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import logging
import math
import threading
import time
from abc import ABC, abstractmethod
from collections.abc import Callable, Generator, Iterator, Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime, timedelta
from email.utils import parsedate_to_datetime
from typing import Any, Literal

import httpx

from de_core.errors import PermanentSourceError, RetryPolicy, TransientSourceError, retry
from de_core.extract.base import BaseSource, Record, register_source

logger = logging.getLogger(__name__)


# --------------------------------------------------------------------------- errors


class HttpTransientError(TransientSourceError):
    """HTTP 429, 5xx or a transport failure: worth retrying."""

    def __init__(self, message: str, status: int | None = None, retry_after: float | None = None):
        super().__init__(message)
        self.status = status
        self.retry_after = retry_after


class HttpPermanentError(PermanentSourceError):
    """HTTP 4xx other than 429: retrying won't help."""

    def __init__(self, message: str, status: int):
        super().__init__(message)
        self.status = status


def parse_retry_after(value: str | None, now: datetime | None = None) -> float | None:
    """Seconds to wait from a ``Retry-After`` header (delta-seconds or HTTP date)."""
    if not value:
        return None
    value = value.strip()
    if value.isdigit():
        return float(value)
    try:
        when = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=UTC)
    return max(0.0, (when - (now or datetime.now(UTC))).total_seconds())


def raise_for_status(response: httpx.Response) -> None:
    """Map an HTTP status to the de_core error classes."""
    status = response.status_code
    if 200 <= status < 300:
        return
    where = f"{response.request.method} {response.request.url.copy_with(query=None)}"
    if status == 429 or status >= 500:
        raise HttpTransientError(
            f"{where} returned {status}",
            status=status,
            retry_after=parse_retry_after(response.headers.get("Retry-After")),
        )
    raise HttpPermanentError(f"{where} returned {status}", status=status)


# --------------------------------------------------------------------------- auth


class ApiKeyAuth(httpx.Auth):
    """API key sent as a header (default) or a query parameter."""

    def __init__(
        self, value: str, name: str = "X-Api-Key", location: Literal["header", "query"] = "header"
    ) -> None:
        self.value, self.name, self.location = value, name, location

    def auth_flow(self, request: httpx.Request) -> Generator[httpx.Request, httpx.Response, None]:
        if self.location == "header":
            request.headers[self.name] = self.value
        else:
            request.url = request.url.copy_merge_params({self.name: self.value})
        yield request


class BearerAuth(httpx.Auth):
    """A fixed bearer token."""

    def __init__(self, token: str) -> None:
        self.token = token

    def auth_flow(self, request: httpx.Request) -> Generator[httpx.Request, httpx.Response, None]:
        request.headers["Authorization"] = f"Bearer {self.token}"
        yield request


class OAuthClientCredentials(httpx.Auth):
    """OAuth 2 client-credentials flow with refresh before expiry and once on HTTP 401."""

    requires_response_body = True

    def __init__(
        self,
        token_url: str,
        client_id: str,
        client_secret: str,
        scope: str | None = None,
        refresh_margin: float = 30.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.token_url = token_url
        self.client_id = client_id
        self.client_secret = client_secret
        self.scope = scope
        self.refresh_margin = refresh_margin
        self._clock = clock
        self._lock = threading.Lock()
        self._token: str | None = None
        self._expires_at = 0.0
        self.token_requests = 0

    def _token_request(self) -> httpx.Request:
        data = {
            "grant_type": "client_credentials",
            "client_id": self.client_id,
            "client_secret": self.client_secret,
        }
        if self.scope:
            data["scope"] = self.scope
        return httpx.Request("POST", self.token_url, data=data)

    def _store(self, response: httpx.Response) -> str:
        raise_for_status(response)
        body = response.json()
        token = str(body["access_token"])
        expires_in = float(body.get("expires_in", 3600))
        with self._lock:
            self._token = token
            self._expires_at = self._clock() + expires_in
            self.token_requests += 1
        return token

    def _valid_token(self) -> str | None:
        with self._lock:
            if self._token and self._clock() < self._expires_at - self.refresh_margin:
                return self._token
        return None

    def auth_flow(self, request: httpx.Request) -> Generator[httpx.Request, httpx.Response, None]:
        token = self._valid_token()
        if token is None:
            token = self._store((yield self._token_request()))
        request.headers["Authorization"] = f"Bearer {token}"
        response = yield request
        if response.status_code == 401:
            token = self._store((yield self._token_request()))
            request.headers["Authorization"] = f"Bearer {token}"
            yield request


# --------------------------------------------------------------------------- rate limit


class RateLimiter:
    """Thread-safe token bucket: ``rate`` requests a second with bursts up to ``burst``."""

    def __init__(
        self,
        rate: float,
        burst: int = 1,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if rate <= 0 or burst < 1:
            raise ValueError("rate must be positive and burst at least 1")
        self.rate, self.burst = rate, burst
        self._clock, self._sleep = clock, sleep
        self._tokens = float(burst)
        self._last = clock()
        self._lock = threading.Lock()

    def acquire(self) -> float:
        """Take one token, sleeping as long as needed. Returns the seconds waited."""
        with self._lock:
            now = self._clock()
            self._tokens = min(self.burst, self._tokens + (now - self._last) * self.rate)
            self._last = now
            self._tokens -= 1
            wait = max(0.0, -self._tokens / self.rate)
        if wait:
            self._sleep(wait)
        return wait


# --------------------------------------------------------------------------- pages


def get_path(obj: Any, path: str | None) -> Any:
    """Walk a dotted path (``hits.total.value``, ``data.0.id``); ``None`` if any step is missing."""
    if not path:
        return obj
    for part in path.split("."):
        if isinstance(obj, Mapping) and part in obj:
            obj = obj[part]
        elif isinstance(obj, list) and part.isdigit() and int(part) < len(obj):
            obj = obj[int(part)]
        else:
            return None
    return obj


@dataclass(frozen=True)
class PageRequest:
    """Parameters for one page; ``url`` overrides the endpoint for next-link pagination."""

    params: Mapping[str, Any]
    page: int
    url: str | None = None


@dataclass(frozen=True)
class Page:
    """One parsed response."""

    request: PageRequest
    records: list[Record]
    total: int | None
    body: Any


class Paginator(ABC):
    """Decides which page to fetch next."""

    @abstractmethod
    def first(self, params: Mapping[str, Any]) -> PageRequest:
        """The first page for these base parameters."""

    @abstractmethod
    def next(self, page: Page) -> PageRequest | None:
        """The page after ``page``, or ``None`` when done."""

    def remaining(self, first: Page) -> list[PageRequest] | None:
        """Every page after ``first`` when the total is known (enables parallel fetch)."""
        return None


@dataclass(frozen=True)
class OffsetPaginator(Paginator):
    """``offset``/``limit`` style (FDIC BankFind, CFPB ``frm``/``size``)."""

    page_size: int = 100
    offset_param: str = "offset"
    limit_param: str = "limit"

    def first(self, params: Mapping[str, Any]) -> PageRequest:
        return PageRequest({**params, self.offset_param: 0, self.limit_param: self.page_size}, 1)

    def next(self, page: Page) -> PageRequest | None:
        offset = int(page.request.params[self.offset_param]) + self.page_size
        if len(page.records) < self.page_size or (page.total is not None and offset >= page.total):
            return None
        return PageRequest(
            {**page.request.params, self.offset_param: offset}, page.request.page + 1
        )

    def remaining(self, first: Page) -> list[PageRequest] | None:
        if first.total is None:
            return None
        base = first.request.params
        return [
            PageRequest({**base, self.offset_param: off}, i)
            for i, off in enumerate(range(self.page_size, first.total, self.page_size), start=2)
        ]


@dataclass(frozen=True)
class PageNumberPaginator(Paginator):
    """``page``/``per_page`` style, pages numbered from ``start``."""

    page_size: int = 100
    page_param: str = "page"
    size_param: str = "per_page"
    start: int = 1

    def first(self, params: Mapping[str, Any]) -> PageRequest:
        return PageRequest(
            {**params, self.page_param: self.start, self.size_param: self.page_size}, 1
        )

    def next(self, page: Page) -> PageRequest | None:
        number = int(page.request.params[self.page_param]) + 1
        if len(page.records) < self.page_size:
            return None
        if page.total is not None and (number - self.start) * self.page_size >= page.total:
            return None
        return PageRequest({**page.request.params, self.page_param: number}, page.request.page + 1)

    def remaining(self, first: Page) -> list[PageRequest] | None:
        if first.total is None:
            return None
        pages = math.ceil(first.total / self.page_size)
        base = first.request.params
        return [
            PageRequest({**base, self.page_param: self.start + i}, i + 1) for i in range(1, pages)
        ]


@dataclass(frozen=True)
class CursorPaginator(Paginator):
    """Cursor token or next-link pagination; always sequential.

    ``next_path`` points at the cursor in the body. With ``cursor_param`` the cursor is sent
    as that query parameter; without it the value is a full next-page URL.
    """

    next_path: str
    cursor_param: str | None = None

    def first(self, params: Mapping[str, Any]) -> PageRequest:
        return PageRequest(dict(params), 1)

    def next(self, page: Page) -> PageRequest | None:
        cursor = get_path(page.body, self.next_path)
        if not cursor:
            return None
        if self.cursor_param:
            return PageRequest(
                {**page.request.params, self.cursor_param: cursor}, page.request.page + 1
            )
        return PageRequest({}, page.request.page + 1, url=str(cursor))


@dataclass(frozen=True)
class DateSlicing:
    """Split ``[start, end)`` into windows of ``step``, each widened backwards by ``overlap``.

    Overlap re-reads the edge of the previous window so records that move between pages
    while the window is read are not missed; ``dedup_keys`` on the source removes the
    repeats.
    """

    start: date | datetime
    end: date | datetime
    step: timedelta
    from_param: str = "date_from"
    to_param: str = "date_to"
    overlap: timedelta = timedelta(0)
    fmt: str = "%Y-%m-%d"

    def windows(self) -> list[tuple[date | datetime, date | datetime]]:
        if self.step <= timedelta(0):
            raise ValueError("step must be positive")
        out: list[tuple[date | datetime, date | datetime]] = []
        cursor = self.start
        while cursor < self.end:
            upper = min(cursor + self.step, self.end)
            lower = max(self.start, cursor - self.overlap) if out else cursor
            out.append((lower, upper))
            cursor = upper
        return out

    def params(self, window: tuple[date | datetime, date | datetime]) -> dict[str, str]:
        return {
            self.from_param: window[0].strftime(self.fmt),
            self.to_param: window[1].strftime(self.fmt),
        }


# --------------------------------------------------------------------------- logging


@dataclass(frozen=True)
class CallLog:
    """One HTTP request, as stored in ``ctl.api_extract``."""

    endpoint: str
    params_hash: str
    page: int
    http_status: int | None
    rows_returned: int
    source_reported_total: int | None
    retry_count: int
    duration_ms: int


@dataclass
class ExtractStats:
    """Counters for one ``read()``."""

    pages: int = 0
    raw_records: int = 0
    records: int = 0
    duplicates_removed: int = 0
    boundary_conflicts: int = 0
    http_calls: int = 0
    retries: int = 0
    source_reported_total: int | None = None
    calls: list[CallLog] = field(default_factory=list)


def params_hash(params: Mapping[str, Any]) -> str:
    """SHA-256 of the request parameters, independent of their order."""
    canonical = json.dumps(dict(params), sort_keys=True, default=str, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


# --------------------------------------------------------------------------- source


@register_source("http_json")
@dataclass(kw_only=True)
class HttpJsonSource(BaseSource):
    """One paginated endpoint.

    ``records_path`` locates the list of records in a JSON body, ``record_path`` unwraps each
    item (FDIC ``data``, CFPB ``_source``), ``total_path`` locates the reported total. With
    ``response_format="csv"`` every CSV row is a record (ECB SDMX ``csvdata``).
    ``record_transform`` (for example field renaming) runs on each record before dedup.
    """

    base_url: str
    endpoint: str
    paginator: Paginator
    params: Mapping[str, Any] = field(default_factory=dict)
    records_path: str | None = None
    record_path: str | None = None
    total_path: str | None = None
    response_format: Literal["json", "csv"] = "json"
    auth: httpx.Auth | None = None
    headers: Mapping[str, str] = field(default_factory=dict)
    timeout: float = 30.0
    retry_policy: RetryPolicy = field(default_factory=lambda: RetryPolicy(max_attempts=4))
    rate_limiter: RateLimiter | None = None
    concurrency: int = 1
    date_slicing: DateSlicing | None = None
    dedup_keys: tuple[str, ...] = ()
    transport: httpx.BaseTransport | None = None
    sleep: Callable[[float], None] = time.sleep
    record_transform: Callable[[Record], Record] | None = None
    stats: ExtractStats = field(default_factory=ExtractStats, init=False)

    def __post_init__(self) -> None:
        if self.concurrency < 1:
            raise ValueError("concurrency must be at least 1")
        if self.date_slicing and self.date_slicing.overlap and not self.dedup_keys:
            raise ValueError("date slicing with overlap needs dedup_keys to remove repeats")
        self._lock = threading.Lock()

    # -- HTTP

    def _client(self) -> httpx.Client:
        return httpx.Client(
            base_url=self.base_url,
            auth=self.auth,
            headers=dict(self.headers),
            timeout=self.timeout,
            transport=self.transport,
            limits=httpx.Limits(
                max_connections=2 * self.concurrency, max_keepalive_connections=self.concurrency
            ),
        )

    def _fetch(self, client: httpx.Client, request: PageRequest) -> Page:
        state: dict[str, Any] = {"retries": 0, "retry_after": None}

        def on_retry(attempt: int, exc: BaseException, delay: float) -> None:
            state["retries"] += 1
            state["retry_after"] = getattr(exc, "retry_after", None)
            logger.warning(
                "retrying HTTP call",
                extra={
                    "endpoint": self.endpoint,
                    "page": request.page,
                    "attempt": attempt,
                    "error": str(exc),
                },
            )

        def sleeper(delay: float) -> None:
            self.sleep(max(delay, state["retry_after"] or 0.0))

        @retry(self.retry_policy, on_retry=on_retry, sleep=sleeper)
        def call() -> httpx.Response:
            if self.rate_limiter is not None:
                self.rate_limiter.acquire()
            with self._lock:
                self.stats.http_calls += 1
            try:
                response = client.get(request.url or self.endpoint, params=dict(request.params))
            except httpx.TransportError as exc:
                raise HttpTransientError(f"{self.endpoint}: {exc!r}") from exc
            raise_for_status(response)
            return response

        started = time.perf_counter()
        hashed = params_hash(request.params if request.url is None else {"url": request.url})

        def record(status: int | None, page: Page | None) -> None:
            log = CallLog(
                endpoint=self.endpoint,
                params_hash=hashed,
                page=request.page,
                http_status=status,
                rows_returned=len(page.records) if page else 0,
                source_reported_total=page.total if page else None,
                retry_count=state["retries"],
                duration_ms=int((time.perf_counter() - started) * 1000),
            )
            with self._lock:
                self.stats.calls.append(log)
                self.stats.retries += state["retries"]
                if page is not None:
                    self.stats.pages += 1

        try:
            response = call()
        except (HttpTransientError, HttpPermanentError) as exc:
            record(exc.status, None)
            raise
        page = self._parse(request, response)
        record(response.status_code, page)
        return page

    def _parse(self, request: PageRequest, response: httpx.Response) -> Page:
        if self.response_format == "csv":
            rows: list[Record] = [dict(r) for r in csv.DictReader(io.StringIO(response.text))]
            return Page(request, rows, None, None)
        body = response.json()
        items = get_path(body, self.records_path)
        if items is None:
            items = []
        if not isinstance(items, list):
            raise HttpPermanentError(
                f"{self.endpoint}: {self.records_path!r} is not a list", status=response.status_code
            )
        records: list[Record] = []
        for item in items:
            value = get_path(item, self.record_path)
            if isinstance(value, Mapping):
                records.append(dict(value))
        raw_total = get_path(body, self.total_path) if self.total_path else None
        total = int(raw_total) if isinstance(raw_total, int | float | str) else None
        return Page(request, records, total, body)

    # -- pages

    def _pages(self, client: httpx.Client, params: Mapping[str, Any]) -> Iterator[Page]:
        first = self._fetch(client, self.paginator.first(params))
        yield first
        rest = self.paginator.remaining(first) if self.concurrency > 1 else None
        if rest is not None:
            with ThreadPoolExecutor(max_workers=self.concurrency) as pool:
                yield from pool.map(lambda r: self._fetch(client, r), rest)
            return
        page = first
        while (following := self.paginator.next(page)) is not None:
            page = self._fetch(client, following)
            yield page

    def _slices(self) -> list[Mapping[str, Any]]:
        if self.date_slicing is None:
            return [dict(self.params)]
        return [{**self.params, **self.date_slicing.params(w)} for w in self.date_slicing.windows()]

    def read(self) -> Iterator[Record]:
        """Stream every record across slices and pages, removing repeats by ``dedup_keys``."""
        self.stats = ExtractStats()
        seen: dict[tuple[Any, ...], str] = {}
        totals: list[int | None] = []
        with self._client() as client:
            for slice_params in self._slices():
                first_page = True
                for page in self._pages(client, slice_params):
                    if first_page:
                        totals.append(page.total)
                        first_page = False
                    for raw in page.records:
                        self.stats.raw_records += 1
                        record = self.record_transform(raw) if self.record_transform else raw
                        if self.dedup_keys:
                            key = tuple(get_path(record, k) for k in self.dedup_keys)
                            digest = hashlib.sha256(
                                json.dumps(record, sort_keys=True, default=str).encode()
                            ).hexdigest()
                            if key in seen:
                                self.stats.duplicates_removed += 1
                                if seen[key] != digest:
                                    self.stats.boundary_conflicts += 1
                                    logger.warning(
                                        "same key with different content; kept the first",
                                        extra={"endpoint": self.endpoint, "key": list(key)},
                                    )
                                continue
                            seen[key] = digest
                        self.stats.records += 1
                        yield record
        if totals and all(t is not None for t in totals):
            self.stats.source_reported_total = sum(t for t in totals if t is not None)

    def with_params(self, **params: Any) -> HttpJsonSource:
        """A copy with extra base parameters (for example an Airflow data interval)."""
        return replace(self, params={**self.params, **params})
