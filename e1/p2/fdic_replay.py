"""Offline FDIC BankFind replay: serves recorded records shaped like ``api.fdic.gov/banks``.

Understands the parts of the API the FDIC pipeline uses: ``offset``/``limit`` paging,
``filters=REPDTE:<YYYYMMDD>`` on ``/financials`` and ``filters=PROCDATE:[<date> TO *]`` on
``/history``. Responses are ``{"meta": {"total": N}, "data": [{"data": {...}, "score": 0}]}``.

Used by the FDIC tests and by the inspector demo database (``de_core.inspect.demo``); the
recorded records live in ``tests/e1/p2/fixtures`` (pass another folder as ``fixtures_dir``).
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import httpx

FIXTURES = Path(__file__).resolve().parents[2] / "tests" / "e1" / "p2" / "fixtures"
_PROCDATE = re.compile(r"^PROCDATE:\[(\d{4}-\d{2}-\d{2}) TO \*\]$")
_REPDTE = re.compile(r"^REPDTE:(\d{8})$")


def fixture(name: str, fixtures_dir: Path = FIXTURES) -> list[dict[str, Any]]:
    data: list[dict[str, Any]] = json.loads((fixtures_dir / f"fdic_{name}.json").read_text())
    return data


class FdicReplay:
    """Callable for ``httpx.MockTransport``; records every request it serves."""

    def __init__(
        self,
        *,
        institutions: list[dict[str, Any]] | None = None,
        financials: list[dict[str, Any]] | None = None,
        history: list[dict[str, Any]] | None = None,
        ignore_filters: bool = False,
        fixtures_dir: Path = FIXTURES,
    ) -> None:
        def recorded(name: str, given: list[dict[str, Any]] | None) -> list[dict[str, Any]]:
            return given if given is not None else fixture(name, fixtures_dir)

        self.data = {
            "institutions": recorded("institutions", institutions),
            "financials": recorded("financials", financials),
            "history": recorded("history", history),
        }
        self.ignore_filters = ignore_filters
        self.requests: list[httpx.Request] = []

    @property
    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self)

    def _filter(self, endpoint: str, rows: list[dict[str, Any]], filters: str | None) -> list[Any]:
        if filters is None or self.ignore_filters:
            return rows
        if endpoint == "financials":
            m = _REPDTE.match(filters)
            assert m, f"unexpected financials filter {filters!r}"
            return [r for r in rows if r["REPDTE"] == m.group(1)]
        if endpoint == "history":
            m = _PROCDATE.match(filters)
            assert m, f"unexpected history filter {filters!r}"
            return [r for r in rows if r["PROCDATE"] >= m.group(1)]
        raise AssertionError(f"no filters expected on {endpoint}")

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        endpoint = request.url.path.rstrip("/").rsplit("/", 1)[-1]
        if endpoint not in self.data:
            return httpx.Response(404, json={"error": "not found"})
        params = request.url.params
        rows = self._filter(endpoint, self.data[endpoint], params.get("filters"))
        sort = params.get("sort_by")
        if sort:
            rows = sorted(rows, key=lambda r: str(r.get(sort, "")))
        offset, limit = int(params.get("offset", 0)), int(params.get("limit", 10))
        page = rows[offset : offset + limit]
        body = {
            "meta": {"total": len(rows), "parameters": dict(params)},
            "data": [{"data": r, "score": 0} for r in page],
            "totals": {"count": len(rows)},
        }
        return httpx.Response(200, json=body)

    def filters_sent(self, endpoint: str) -> list[str | None]:
        return [
            r.url.params.get("filters")
            for r in self.requests
            if r.url.path.rstrip("/").endswith(endpoint)
        ]
