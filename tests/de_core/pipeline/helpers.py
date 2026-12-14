"""Offline CFPB fixtures: a ZIP of the bulk CSV and a search-API replay transport."""

from __future__ import annotations

import io
import json
import zipfile
from datetime import date, datetime
from pathlib import Path
from typing import Any

import httpx

from de_core.config import LoadedConfig, load_config

FIXTURES = Path(__file__).parent / "fixtures"
REPO = Path(__file__).resolve().parents[3]
CFPB_PIPELINE = REPO / "specs" / "E1-uae-bank" / "P2-orchestration" / "cfpb" / "pipeline.yaml"
BULK_URL = "https://files.consumerfinance.gov/ccdb/complaints.csv.zip"


def load_cfpb() -> LoadedConfig:
    return load_config(CFPB_PIPELINE)


def csv_text() -> str:
    return (FIXTURES / "cfpb_complaints.csv").read_text()


def zip_bytes(member: str = "complaints.csv", text: str | None = None) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(member, text if text is not None else csv_text())
    return buffer.getvalue()


def api_records() -> list[dict[str, Any]]:
    data: list[dict[str, Any]] = json.loads((FIXTURES / "cfpb_api_records.json").read_text())
    return data


def _day(value: str) -> date:
    return datetime.fromisoformat(value[:10]).date()


class CfpbReplay:
    """Serves the bulk ZIP and the search API (date window + ``frm``/``size`` paging)."""

    def __init__(
        self,
        records: list[dict[str, Any]] | None = None,
        *,
        zip_payload: bytes | None = None,
        ignore_dates: bool = False,
    ) -> None:
        self.records = records if records is not None else api_records()
        self.zip_payload = zip_payload if zip_payload is not None else zip_bytes()
        self.ignore_dates = ignore_dates
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if request.url.path.endswith(".zip"):
            return httpx.Response(200, content=self.zip_payload)
        params = request.url.params
        rows = self.records
        if not self.ignore_dates and "date_received_min" in params:
            low = date.fromisoformat(params["date_received_min"])
            high = date.fromisoformat(params["date_received_max"])
            rows = [r for r in rows if low <= _day(r["date_received"]) <= high]
        frm, size = int(params.get("frm", 0)), int(params.get("size", 1000))
        page = rows[frm : frm + size]
        body = {
            "hits": {
                "total": {"value": len(rows), "relation": "eq"},
                "hits": [{"_index": "complaint-public", "_source": r} for r in page],
            }
        }
        return httpx.Response(200, json=body)

    @property
    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self)
