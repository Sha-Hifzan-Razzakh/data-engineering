"""Pure GLEIF helpers: delta choice, publish ids, LEI check digits, filters, record prep."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import httpx
import pytest

from e1.p5 import gleif
from tests.e1.p5.gleif_fixtures import LEI

NOW = datetime(2025, 11, 3, 12, 0, tzinfo=UTC)


def test_download_url_patterns() -> None:
    base = "https://goldencopy.gleif.org/api/v2/golden-copies/publishes"
    assert gleif.download_url("lei2") == f"{base}/lei2/latest.csv"
    assert gleif.download_url("rr", delta="LastWeek") == f"{base}/rr/latest.csv?delta=LastWeek"


@pytest.mark.parametrize(
    ("gap", "expected"),
    [
        (timedelta(hours=6), "IntraDay"),
        (timedelta(hours=20), "LastDay"),
        (timedelta(days=5), "LastWeek"),
        (timedelta(days=20), "LastMonth"),
        (timedelta(days=40), None),
    ],
)
def test_choose_delta_smallest_covering_file(gap: timedelta, expected: str | None) -> None:
    assert gleif.choose_delta(NOW - gap, NOW) == expected


def test_choose_delta_first_load_is_full() -> None:
    assert gleif.choose_delta(None, NOW) is None


def test_parse_publish_from_file_name() -> None:
    parsed = gleif.parse_publish(
        "/storage/golden-copy-files/2025/11/03/20251103-0800-gleif-goldencopy-lei2-golden-copy.csv.zip"
    )
    assert parsed == ("20251103-0800", datetime(2025, 11, 3, 8, 0, tzinfo=UTC))
    assert gleif.parse_publish("latest.csv") is None
    assert gleif.parse_publish(None) is None


def test_lei_check_digits() -> None:
    assert all(gleif.lei_check_ok(v) for v in LEI.values())
    assert gleif.lei_check_ok("5493001KJTIIGC8Y1R12")
    assert not gleif.lei_check_ok("5493E1AAAAAAAAAAAA00")  # wrong check digits
    assert not gleif.lei_check_ok("SHORT")
    assert not gleif.lei_check_ok(None)


def test_in_scope_keeps_us_and_ae_legal_or_hq() -> None:
    assert gleif.in_scope({"legal_country": "us", "hq_country": "GB"})
    assert gleif.in_scope({"legal_country": "GB", "hq_country": "AE"})
    assert not gleif.in_scope({"legal_country": "DE", "hq_country": "DE"})
    assert not gleif.in_scope({"legal_country": None, "hq_country": ""})


def test_changed_since_uses_last_update() -> None:
    since = datetime(2025, 10, 1, tzinfo=UTC)
    assert gleif.changed_since({"last_update_date": "2025-11-03T09:15:00Z"}, since)
    assert not gleif.changed_since({"last_update_date": "2025-09-01T00:00:00+00:00"}, since)
    assert gleif.changed_since({"last_update_date": None}, since)  # unknown: keep
    assert gleif.changed_since({"last_update_date": "2020-01-01"}, None)


def test_prepare_lei_record_other_names_status_and_check() -> None:
    record = {
        "lei": LEI["A"],
        "entity_status": "NULL",
        "entity_otherentitynames_otherentityname_2": "Second",
        "entity_otherentitynames_otherentityname_1": "First",
        "entity_otherentitynames_otherentityname_1_type": "PREVIOUS_LEGAL_NAME",
        "entity_otherentitynames_otherentityname_3": " ",
    }
    out = gleif.prepare_lei_record(record)
    assert out["other_names"] == ["First", "Second"]
    assert out["entity_status_clean"] is None
    assert out["lei_check_ok"] == "true"
    assert (
        gleif.prepare_lei_record({"lei": "X", "entity_status": "active"})["entity_status_clean"]
        == "ACTIVE"
    )


def test_relationship_types_and_scope() -> None:
    direct = gleif.prepare_relationship(
        {
            "relationship_type_raw": "is_directly_consolidated_by",
            "child_lei": LEI["B"],
            "parent_lei": LEI["A"],
        }
    )
    branch = gleif.prepare_relationship({"relationship_type_raw": "IS_INTERNATIONAL_BRANCH_OF"})
    assert direct["relationship_type"] == "direct_parent"
    assert branch["relationship_type"] is None
    leis = frozenset({LEI["A"]})
    assert gleif.relationship_in_scope(direct, leis)
    assert not gleif.relationship_in_scope(direct, frozenset({LEI["X"]}))
    assert not gleif.relationship_in_scope(branch, None)


def test_resolve_publish_follows_redirect_without_downloading() -> None:
    target = (
        "/storage/golden-copy-files/2025/11/03/"
        "20251103-0800-gleif-goldencopy-rr-golden-copy.csv.zip"
    )
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(302, headers={"location": target})

    publish = gleif.resolve_publish("rr", "LastDay", transport=httpx.MockTransport(handler))
    assert len(seen) == 1 and seen[0].url.params["delta"] == "LastDay"
    assert publish.url == "https://goldencopy.gleif.org" + target
    assert publish.publish_id == "20251103-0800"
    assert publish.delta == "LastDay"


def test_resolve_publish_without_publish_id_falls_back_to_latest() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=b"zip bytes")

    publish = gleif.resolve_publish("lei2", None, transport=httpx.MockTransport(handler))
    assert publish.publish_id == "latest" and publish.published_at is None
