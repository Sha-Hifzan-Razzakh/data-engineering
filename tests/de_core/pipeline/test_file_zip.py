"""The bulk file source streams CSV rows out of a ZIP (or a plain CSV) with snake_case keys."""

from __future__ import annotations

from pathlib import Path

import httpx
import pytest

from de_core.errors import PermanentSourceError
from de_core.extract import ZipCsvSource, build_bulk_source, normalise_header, renamer
from de_core.pipeline.api_pipeline import build_source
from tests.de_core.pipeline.helpers import BULK_URL, CfpbReplay, load_cfpb, zip_bytes


def test_normalise_header() -> None:
    assert normalise_header("Consumer consent provided?") == "consumer_consent_provided"
    assert normalise_header("ZIP code") == "zip_code"
    assert normalise_header(" Sub-product ") == "sub_product"


def test_first_load_reads_every_row_from_the_downloaded_zip() -> None:
    replay = CfpbReplay()
    source = ZipCsvSource(url=BULK_URL, member="complaints.csv", transport=replay.transport)
    rows = list(source.read())
    assert [r["complaint_id"] for r in rows] == ["101", "102", "103", "104", "105"]
    assert rows[1]["consumer_complaint_narrative"].startswith(
        'I was charged twice, and XXXX said "wait".\n'
    )
    assert rows[1]["tags"] == "Older American, Servicemember"
    assert source.stats.records == 5 and source.stats.source_reported_total == 5
    assert source.stats.http_calls == 1
    assert len(replay.requests) == 1


def test_local_csv_and_field_map(tmp_path: Path) -> None:
    file = tmp_path / "x.csv"
    file.write_text("Complaint ID,Timely response?\n1,Yes\n\n2,No\n")
    source = ZipCsvSource(path=file, record_transform=renamer({"timely": "timely_response"}))
    assert list(source.read()) == [
        {"complaint_id": "1", "timely": "Yes"},
        {"complaint_id": "2", "timely": "No"},
    ]


def test_missing_member_is_permanent(tmp_path: Path) -> None:
    file = tmp_path / "x.zip"
    file.write_bytes(zip_bytes(member="other.csv"))
    with pytest.raises(PermanentSourceError, match="not in archive"):
        list(ZipCsvSource(path=file, member="complaints.csv").read())


def test_single_member_zip_needs_no_member_name(tmp_path: Path) -> None:
    file = tmp_path / "x.zip"
    file.write_bytes(zip_bytes(member="anything.csv"))
    assert len(list(ZipCsvSource(path=file).read())) == 5


def test_download_error_status_is_raised() -> None:
    transport = httpx.MockTransport(lambda r: httpx.Response(404))
    with pytest.raises(PermanentSourceError):
        list(ZipCsvSource(url=BULK_URL, transport=transport).read())


def test_built_from_config() -> None:
    entity = load_cfpb().config.entity("complaint")
    assert entity.bulk is not None
    source = build_bulk_source(entity.bulk)
    assert source.url == BULK_URL and source.member == "complaints.csv"
    assert isinstance(build_source(entity, "bulk"), ZipCsvSource)
