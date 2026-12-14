"""Replay transport over recorded-shape fixtures."""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx

from de_core.extract import HttpJsonSource, OffsetPaginator

FIXTURES = Path(__file__).parent / "fixtures"
CFPB_BASE = "https://www.consumerfinance.gov"
CFPB_PATH = "/data-research/consumer-complaints/search/api/v1/"


def fixture_json(name: str) -> Any:
    return json.loads((FIXTURES / name).read_text())


def fixture_text(name: str) -> str:
    return (FIXTURES / name).read_text()


class Recorder:
    """Wraps a handler and keeps every request it saw."""

    def __init__(self, handler: Callable[[httpx.Request], httpx.Response]) -> None:
        self.handler = handler
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        return self.handler(request)

    @property
    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self)


def cfpb_pages(request: httpx.Request) -> httpx.Response:
    """Serve cfpb_page_1..3 by the ``frm`` offset (page size 2)."""
    offset = int(request.url.params.get("frm", "0"))
    page = offset // 2 + 1
    if page > 3:
        return httpx.Response(200, json={"hits": {"total": {"value": 5}, "hits": []}})
    return httpx.Response(200, json=fixture_json(f"cfpb_page_{page}.json"))


def cfpb_source(transport: httpx.BaseTransport, **overrides: Any) -> HttpJsonSource:
    options: dict[str, Any] = {
        "base_url": CFPB_BASE,
        "endpoint": CFPB_PATH,
        "paginator": OffsetPaginator(page_size=2, offset_param="frm", limit_param="size"),
        "params": {"format": "json", "no_aggs": "true"},
        "records_path": "hits.hits",
        "record_path": "_source",
        "total_path": "hits.total.value",
        "transport": transport,
        "sleep": lambda _s: None,
    }
    options.update(overrides)
    return HttpJsonSource(**options)
