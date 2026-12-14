"""HttpJsonSource: retries, failures, pagination, slicing, auth, rate limits, formats."""

from __future__ import annotations

from datetime import date, timedelta
from typing import Any

import httpx
import pytest

from de_core.errors import ConfigError, RetryPolicy
from de_core.extract import (
    ApiKeyAuth,
    BearerAuth,
    CursorPaginator,
    DateSlicing,
    HttpJsonSource,
    HttpPermanentError,
    HttpTransientError,
    OAuthClientCredentials,
    OffsetPaginator,
    PageNumberPaginator,
    RateLimiter,
    create_source,
    source_types,
)
from de_core.extract.http_json import parse_retry_after
from tests.de_core.extract.helpers import (
    CFPB_PATH,
    Recorder,
    cfpb_pages,
    cfpb_source,
    fixture_json,
    fixture_text,
)

FAST = RetryPolicy(max_attempts=4, base_delay=0.5, jitter=0.0)


def test_mocked_429_then_200_retries_and_succeeds_honouring_retry_after() -> None:
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] == 1:
            return httpx.Response(429, headers={"Retry-After": "7"})
        return cfpb_pages(request)

    waits: list[float] = []
    source = cfpb_source(Recorder(handler).transport, retry_policy=FAST, sleep=waits.append)
    records = list(source.read())

    assert len(records) == 5
    assert waits == [7.0]  # Retry-After (7 s) beats the 0.5 s backoff
    assert source.stats.retries == 1
    assert source.stats.calls[0].retry_count == 1
    assert source.stats.calls[0].http_status == 200


def test_5xx_retries_with_growing_waits_then_gives_up() -> None:
    waits: list[float] = []
    rec = Recorder(lambda r: httpx.Response(503))
    source = cfpb_source(rec.transport, retry_policy=FAST, sleep=waits.append)
    with pytest.raises(HttpTransientError) as info:
        list(source.read())
    assert info.value.status == 503
    assert len(rec.requests) == 4
    assert waits == [0.5, 1.0, 2.0]
    assert source.stats.calls[-1].http_status == 503


def test_404_fails_at_once() -> None:
    rec = Recorder(lambda r: httpx.Response(404, json={"error": "not found"}))
    source = cfpb_source(rec.transport, retry_policy=FAST)
    with pytest.raises(HttpPermanentError) as info:
        list(source.read())
    assert info.value.status == 404
    assert len(rec.requests) == 1
    assert source.stats.retries == 0


def test_transport_error_is_transient() -> None:
    attempts = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        attempts["n"] += 1
        if attempts["n"] == 1:
            raise httpx.ConnectError("connection reset", request=request)
        return cfpb_pages(request)

    source = cfpb_source(Recorder(handler).transport, retry_policy=FAST)
    assert len(list(source.read())) == 5


def test_offset_pagination_across_3_pages_returns_every_record_once() -> None:
    rec = Recorder(cfpb_pages)
    source = cfpb_source(rec.transport)
    ids = [r["complaint_id"] for r in source.read()]

    assert ids == [str(9000000 + i) for i in range(1, 6)]
    assert [r.url.params["frm"] for r in rec.requests] == ["0", "2", "4"]
    assert source.stats.pages == 3
    assert source.stats.source_reported_total == 5
    assert [c.page for c in source.stats.calls] == [1, 2, 3]


def test_concurrent_pages_return_every_record_once_in_order() -> None:
    rec = Recorder(cfpb_pages)
    source = cfpb_source(rec.transport, concurrency=3)
    ids = [r["complaint_id"] for r in source.read()]
    assert ids == [str(9000000 + i) for i in range(1, 6)]
    assert sorted(r.url.params["frm"] for r in rec.requests) == ["0", "2", "4"]


def test_page_number_pagination_stops_on_short_page() -> None:
    items = [{"id": i} for i in range(5)]

    def handler(request: httpx.Request) -> httpx.Response:
        page = int(request.url.params["page"])
        return httpx.Response(200, json={"items": items[(page - 1) * 2 : page * 2]})

    source = HttpJsonSource(
        base_url="https://api.example.test",
        endpoint="/things",
        paginator=PageNumberPaginator(page_size=2),
        records_path="items",
        transport=httpx.MockTransport(handler),
    )
    assert [r["id"] for r in source.read()] == [0, 1, 2, 3, 4]
    assert source.stats.pages == 3


def test_cursor_next_link_pagination() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/rows":
            return httpx.Response(
                200, json={"rows": [{"id": 1}], "next": "https://api.example.test/v1/rows2"}
            )
        return httpx.Response(200, json={"rows": [{"id": 2}], "next": None})

    source = HttpJsonSource(
        base_url="https://api.example.test",
        endpoint="/v1/rows",
        paginator=CursorPaginator(next_path="next"),
        records_path="rows",
        transport=httpx.MockTransport(handler),
    )
    assert [r["id"] for r in source.read()] == [1, 2]


def test_date_slicing_with_overlap_dedups_boundary_records() -> None:
    # Three one-day windows with a one-day overlap: each window after the first re-reads the
    # previous day, so 2026-11-01 and 2026-11-02 records arrive twice.
    complaints = [
        hit["_source"]
        for n in (1, 2, 3)
        for hit in fixture_json(f"cfpb_page_{n}.json")["hits"]["hits"]
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        lo, hi = request.url.params["date_received_min"], request.url.params["date_received_max"]
        hits = [{"_source": c} for c in complaints if lo <= c["date_received"] < hi]
        return httpx.Response(200, json={"hits": {"total": {"value": len(hits)}, "hits": hits}})

    source = cfpb_source(
        httpx.MockTransport(handler),
        paginator=OffsetPaginator(page_size=100, offset_param="frm", limit_param="size"),
        date_slicing=DateSlicing(
            start=date(2026, 11, 1),
            end=date(2026, 11, 4),
            step=timedelta(days=1),
            overlap=timedelta(days=1),
            from_param="date_received_min",
            to_param="date_received_max",
        ),
        dedup_keys=("complaint_id",),
    )
    ids = [r["complaint_id"] for r in source.read()]

    assert sorted(ids) == [str(9000000 + i) for i in range(1, 6)]
    assert len(ids) == len(set(ids))
    assert source.stats.duplicates_removed == 4  # two records each from 11-01 and 11-02
    assert source.stats.raw_records == 9
    assert source.stats.source_reported_total == 9
    assert source.stats.boundary_conflicts == 0


def test_date_windows_overlap_backwards_only() -> None:
    slicing = DateSlicing(
        start=date(2026, 11, 1),
        end=date(2026, 11, 4),
        step=timedelta(days=1),
        overlap=timedelta(days=1),
    )
    assert slicing.windows() == [
        (date(2026, 11, 1), date(2026, 11, 2)),
        (date(2026, 11, 1), date(2026, 11, 3)),
        (date(2026, 11, 2), date(2026, 11, 4)),
    ]


def test_slicing_with_overlap_requires_dedup_keys() -> None:
    with pytest.raises(ValueError, match="dedup_keys"):
        cfpb_source(
            httpx.MockTransport(cfpb_pages),
            date_slicing=DateSlicing(
                start=date(2026, 11, 1),
                end=date(2026, 11, 2),
                step=timedelta(days=1),
                overlap=timedelta(days=1),
            ),
        )


def test_oauth_token_refresh_on_401_once() -> None:
    tokens = iter(["tok-1", "tok-2"])
    seen_auth: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/oauth/token":
            assert b"grant_type=client_credentials" in request.content
            return httpx.Response(200, json={"access_token": next(tokens), "expires_in": 3600})
        seen_auth.append(request.headers["Authorization"])
        if request.headers["Authorization"] == "Bearer tok-1":
            return httpx.Response(401)
        return httpx.Response(200, json={"items": [{"id": 1}]})

    auth = OAuthClientCredentials(
        token_url="https://api.example.test/oauth/token", client_id="id", client_secret="secret"
    )
    source = HttpJsonSource(
        base_url="https://api.example.test",
        endpoint="/data",
        paginator=PageNumberPaginator(page_size=10),
        records_path="items",
        auth=auth,
        transport=httpx.MockTransport(handler),
    )
    assert list(source.read()) == [{"id": 1}]
    assert seen_auth == ["Bearer tok-1", "Bearer tok-2"]
    assert auth.token_requests == 2


def test_oauth_token_reused_until_near_expiry() -> None:
    now = {"t": 0.0}
    token_calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/oauth/token":
            token_calls["n"] += 1
            return httpx.Response(
                200, json={"access_token": f"t{token_calls['n']}", "expires_in": 100}
            )
        return httpx.Response(200, json={"items": []})

    auth = OAuthClientCredentials(
        "https://api.example.test/oauth/token", "id", "s", refresh_margin=10, clock=lambda: now["t"]
    )
    with httpx.Client(transport=httpx.MockTransport(handler), auth=auth) as client:
        client.get("https://api.example.test/a")
        now["t"] = 50
        client.get("https://api.example.test/a")
        now["t"] = 95  # inside the refresh margin
        client.get("https://api.example.test/a")
    assert token_calls["n"] == 2


@pytest.mark.parametrize(
    ("auth", "check"),
    [
        (ApiKeyAuth("k1"), lambda r: r.headers["X-Api-Key"] == "k1"),
        (
            ApiKeyAuth("k2", name="api_key", location="query"),
            lambda r: r.url.params["api_key"] == "k2",
        ),
        (BearerAuth("b1"), lambda r: r.headers["Authorization"] == "Bearer b1"),
    ],
)
def test_static_auth(auth: httpx.Auth, check: Any) -> None:
    rec = Recorder(lambda r: httpx.Response(200, json={"items": []}))
    source = HttpJsonSource(
        base_url="https://api.example.test",
        endpoint="/x",
        paginator=PageNumberPaginator(),
        records_path="items",
        auth=auth,
        transport=rec.transport,
    )
    list(source.read())
    assert check(rec.requests[0])


def test_rate_limiter_spaces_requests() -> None:
    clock = {"t": 0.0}
    waits: list[float] = []

    def sleep(seconds: float) -> None:
        waits.append(seconds)
        clock["t"] += seconds

    limiter = RateLimiter(rate=2.0, burst=1, clock=lambda: clock["t"], sleep=sleep)
    for _ in range(3):
        limiter.acquire()
    assert waits == [0.5, 0.5]


def test_fdic_envelope_is_unwrapped() -> None:
    source = HttpJsonSource(
        base_url="https://api.fdic.gov",
        endpoint="/banks/institutions",
        paginator=OffsetPaginator(page_size=10),
        records_path="data",
        record_path="data",
        total_path="meta.total",
        transport=httpx.MockTransport(
            lambda r: httpx.Response(200, json=fixture_json("fdic_institutions.json"))
        ),
    )
    rows = list(source.read())
    assert [r["CERT"] for r in rows] == [3511, 628]
    assert source.stats.source_reported_total == 2


def test_ecb_csv_rows_are_records() -> None:
    source = HttpJsonSource(
        base_url="https://data-api.ecb.europa.eu",
        endpoint="/service/data/EXR/D.USD.EUR.SP00.A",
        paginator=CursorPaginator(next_path="next"),
        params={"format": "csvdata"},
        response_format="csv",
        transport=httpx.MockTransport(
            lambda r: httpx.Response(200, text=fixture_text("ecb_usd_eur.csv"))
        ),
    )
    rows = list(source.read())
    assert [r["TIME_PERIOD"] for r in rows] == ["2026-12-01", "2026-12-02", "2026-12-03"]
    assert rows[0]["OBS_VALUE"] == "1.0512"
    assert source.stats.source_reported_total is None


def test_records_path_must_be_a_list() -> None:
    source = cfpb_source(
        httpx.MockTransport(lambda r: httpx.Response(200, json={"hits": {"hits": {"oops": 1}}}))
    )
    with pytest.raises(HttpPermanentError, match="not a list"):
        list(source.read())


def test_call_log_hashes_params_and_endpoint() -> None:
    source = cfpb_source(httpx.MockTransport(cfpb_pages))
    list(source.read())
    hashes = {c.params_hash for c in source.stats.calls}
    assert len(hashes) == 3
    assert all(len(h) == 64 for h in hashes)
    assert {c.endpoint for c in source.stats.calls} == {CFPB_PATH}


def test_parse_retry_after_http_date() -> None:
    from datetime import UTC, datetime

    now = datetime(2026, 12, 11, 12, 0, 0, tzinfo=UTC)
    assert parse_retry_after("Fri, 11 Dec 2026 12:00:30 GMT", now=now) == 30.0
    assert parse_retry_after("12") == 12.0
    assert parse_retry_after("garbage") is None
    assert parse_retry_after(None) is None


def test_factory_builds_http_json_and_rejects_unknown_types() -> None:
    assert "http_json" in source_types()
    source = create_source(
        "http_json", base_url="https://x.test", endpoint="/y", paginator=PageNumberPaginator()
    )
    assert isinstance(source, HttpJsonSource)
    with pytest.raises(ConfigError, match="unknown source type 'ftp'"):
        create_source("ftp")
