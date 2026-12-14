from __future__ import annotations

import datetime as dt
from collections.abc import Iterator
from typing import Any

import pytest
from pydantic import SecretStr

pytest.importorskip("fastapi")

from fastapi.testclient import TestClient

from e1.serving.api.app import create_app
from e1.serving.api.settings import Settings, parse_tokens
from e1.serving.masking import mask_id_bigint
from tests.e1.serving.conftest import SALT, TXN_ACCOUNT, TXN_COUNT

pytestmark = pytest.mark.db

ENG = {"Authorization": "Bearer eng-token"}
ANALYST = {"Authorization": "Bearer analyst-token"}
MORAVIA = {"Authorization": "Bearer moravia-token"}


@pytest.fixture
def client(gold_dsn: str) -> Iterator[TestClient]:
    settings = Settings(
        dsn=SecretStr(gold_dsn),
        salt=SecretStr(SALT),
        tokens=parse_tokens(
            "eng-token=data_engineer,analyst-token=analyst,moravia-token=analyst:south Moravia"
        ),
        max_page_size=5,
    )
    with TestClient(create_app(settings)) as c:
        yield c


def test_health(client: TestClient) -> None:
    assert client.get("/health").json() == {"status": "ok"}


def test_unauthorized_is_401(client: TestClient) -> None:
    assert client.get(f"/accounts/{TXN_ACCOUNT}/balance").status_code == 401
    bad = {"Authorization": "Bearer nope"}
    assert client.get(f"/accounts/{TXN_ACCOUNT}/balance", headers=bad).status_code == 401


def test_analyst_sees_masked_birth_dates_and_ids(client: TestClient) -> None:
    raw: dict[str, Any] = client.get(f"/accounts/{TXN_ACCOUNT}/balance", headers=ENG).json()
    masked: dict[str, Any] = client.get(f"/accounts/{TXN_ACCOUNT}/balance", headers=ANALYST).json()
    assert raw["masked"] is False and masked["masked"] is True
    assert raw["owner"]["birth_date"] == "1993-06-15"
    assert masked["owner"]["birth_date"] == "1993-01-01"
    assert masked["owner"]["gender"] is None and raw["owner"]["gender"] == "F"
    assert masked["owner"]["client_id"] == mask_id_bigint(raw["owner"]["client_id"], SALT)
    assert masked["account_id"] == mask_id_bigint(raw["account_id"], SALT)
    assert masked["closing_balance_aed"] == raw["closing_balance_aed"]
    assert raw["as_of"] == dt.date(2024, 1, 3).isoformat()


def test_region_scope_hides_other_regions(client: TestClient) -> None:
    assert client.get(f"/accounts/{TXN_ACCOUNT}/balance", headers=MORAVIA).status_code == 404
    report = client.get("/segments", headers=MORAVIA).json()
    assert {c["region"] for c in report["cells"]} == {"south Moravia"}


def test_pagination_returns_every_row_once(client: TestClient) -> None:
    seen: list[int] = []
    cursor: str | None = None
    pages = 0
    while True:
        params: dict[str, Any] = {"limit": 3}
        if cursor:
            params["cursor"] = cursor
        page = client.get(
            f"/accounts/{TXN_ACCOUNT}/transactions", headers=ENG, params=params
        ).json()
        seen += [t["trans_id"] for t in page["items"]]
        pages += 1
        cursor = page["next_cursor"]
        if cursor is None:
            break
    assert pages == 3
    assert sorted(seen) == seen and len(seen) == len(set(seen)) == TXN_COUNT


def test_page_size_is_capped(client: TestClient) -> None:
    page = client.get(
        f"/accounts/{TXN_ACCOUNT}/transactions", headers=ENG, params={"limit": 1000}
    ).json()
    assert page["limit"] == 5 and len(page["items"]) == 5 and page["next_cursor"]


def test_bad_cursor_is_400(client: TestClient) -> None:
    r = client.get(f"/accounts/{TXN_ACCOUNT}/transactions", headers=ENG, params={"cursor": "%%%"})
    assert r.status_code == 400


def test_segments_suppress_small_cells_and_total_unsuppressed_only(client: TestClient) -> None:
    report = client.get("/segments", headers=ANALYST, params={"month": "2024-01-01"}).json()
    suppressed = [c for c in report["cells"] if c["suppressed"]]
    assert {c["suppression_reason"] for c in suppressed} == {"primary", "secondary"}
    assert all(c["client_count"] is None for c in suppressed)
    prague = next(t for t in report["region_totals"] if t["region"] == "Prague")
    assert prague["client_count"] == 12


def test_complaints_summary_is_501_until_p2(client: TestClient) -> None:
    assert client.get("/complaints/summary", headers=ENG).status_code == 501
