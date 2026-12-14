"""The golden copy streams: filtering happens row by row, never on a whole file."""

from __future__ import annotations

from pathlib import Path

from e1.p5 import gleif
from e1.p5.common import load_pipeline
from tests.e1.p5.gleif_fixtures import LEI, golden_zip


def _source(tmp_path: Path, chunk_size: int = 64) -> gleif.FilteredSource:
    loaded = load_pipeline("gleif")
    entity = loaded.config.entity("lei_entity")
    path = golden_zip(tmp_path, "lei_records.csv")
    return gleif.file_source(
        entity,
        str(path),
        prepare_record=gleif.prepare_lei_record,
        keep=gleif.in_scope,
        chunk_size=chunk_size,
    )


def test_only_us_and_ae_records_are_kept(tmp_path: Path) -> None:
    source = _source(tmp_path)
    kept = {r["lei"] for r in source.read()}
    # D: legal address GB but headquarters US; E (GB) and F (DE) are dropped.
    assert kept == {LEI[k] for k in ("A", "B", "C", "D", "X", "Y")}
    assert source.rows_read == 8
    assert source.stats.records == 6 and source.stats.source_reported_total == 6


def test_streaming_reads_one_row_at_a_time(tmp_path: Path) -> None:
    source = _source(tmp_path)
    rows = source.read()
    first = next(rows)
    # Only the first CSV row has been read when the first record comes out.
    assert first["lei"] == LEI["A"]
    assert source.rows_read == 1
    rest = list(rows)
    assert source.rows_read == 8 and len(rest) == 5


def test_field_map_and_derived_fields(tmp_path: Path) -> None:
    by_lei = {r["lei"]: r for r in _source(tmp_path).read()}
    a = by_lei[LEI["A"]]
    assert a["legal_name"] == "Gulf Harbour Bancorp, Inc."
    assert a["legal_country"] == "US" and a["managing_lou"] == "5493001KJTIIGC8Y1R12"
    assert a["other_names"] == ["GHB Holdings"]
    assert a["lei_check_ok"] == "true"
    assert by_lei[LEI["Y"]]["entity_status_clean"] is None  # CDF code NULL
