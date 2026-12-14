"""E1-PR-21 tests that need no Spark: paths, Auto Loader options, unzip, archive."""

from __future__ import annotations

import zipfile
from pathlib import Path

import pytest

from e1.p3 import bronze
from e1.p3.bronze import BronzePaths

TRADE = "12345,42000.10,0.0010,42.0001,1704067200123,True,True"


def _zip(folder: Path, name: str, body: str) -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / name
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr(name.replace(".zip", ".csv"), body)
    return path


def test_paths_follow_catalog() -> None:
    paths = BronzePaths("e1_bank_dev")
    assert paths.zip_root == "/Volumes/e1_bank_dev/bronze/landing/binance"
    assert paths.csv_root == "/Volumes/e1_bank_dev/bronze/landing/binance_csv"
    assert paths.checkpoint.endswith("/_checkpoints/binance__trades")
    assert paths.table == "e1_bank_dev.bronze.binance__trades"
    with pytest.raises(ValueError):
        BronzePaths("Bad-Name")


def test_parse_file_name_monthly_and_daily() -> None:
    assert bronze.parse_file_name("/x/BTCUSDT-trades-2024-01.csv") == ("BTCUSDT", "2024-01")
    assert bronze.parse_file_name("file:/x/ETHUSDT-trades-2026-12-10.zip") == (
        "ETHUSDT",
        "2026-12-10",
    )
    with pytest.raises(ValueError):
        bronze.parse_file_name("/x/BTCUSDT-klines-2024-01.csv")


def test_strip_uri() -> None:
    assert bronze.strip_uri("file:/tmp/a.csv") == "/tmp/a.csv"
    assert bronze.strip_uri("file:///tmp/a.csv") == "/tmp/a.csv"
    assert bronze.strip_uri("dbfs:/Volumes/c/s/v/a.csv") == "/Volumes/c/s/v/a.csv"
    assert bronze.strip_uri("/Volumes/c/s/v/a.csv") == "/Volumes/c/s/v/a.csv"


def test_autoloader_options_rescue_without_inference() -> None:
    opts = bronze.autoloader_options(BronzePaths("e1_bank"))
    assert opts["cloudFiles.format"] == "csv"
    assert opts["cloudFiles.schemaEvolutionMode"] == "rescue"
    assert opts["cloudFiles.inferColumnTypes"] == "false"
    assert opts["rescuedDataColumn"] == "_rescued_data"
    assert opts["header"] == "false"
    assert opts["cloudFiles.schemaLocation"].endswith("/_schemas/binance__trades")


def test_schema_keeps_prices_as_text() -> None:
    fields = dict(f.strip().split(" ") for f in bronze.SOURCE_SCHEMA_DDL.split(","))
    assert tuple(fields) == bronze.SOURCE_COLUMNS
    assert fields["price"] == fields["qty"] == fields["quote_qty"] == "STRING"
    assert fields["trade_id"] == fields["time"] == "BIGINT"


def test_extract_csvs_layout_and_rerun(tmp_path: Path) -> None:
    landing = tmp_path / "binance" / "BTCUSDT" / "2024-01"
    zip_path = _zip(landing, "BTCUSDT-trades-2024-01.zip", TRADE + "\n")
    csv_root = tmp_path / "binance_csv"
    first = bronze.extract_csvs([zip_path], csv_root)
    assert first == [csv_root / "BTCUSDT" / "2024-01" / "BTCUSDT-trades-2024-01.csv"]
    assert first[0].read_text() == TRADE + "\n"
    assert not list(first[0].parent.glob(".*.tmp"))  # no half-written file left behind
    mtime = first[0].stat().st_mtime_ns
    assert bronze.extract_csvs([zip_path], csv_root) == first  # rerun leaves it alone
    assert first[0].stat().st_mtime_ns == mtime


def test_extract_rejects_zip_without_single_csv(tmp_path: Path) -> None:
    path = tmp_path / "BTCUSDT-trades-2024-01.zip"
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr("a.csv", TRADE)
        archive.writestr("b.csv", TRADE)
    with pytest.raises(ValueError, match="expected one CSV"):
        bronze.extract_csvs([path], tmp_path / "out")


def test_zip_for_csv_matches_landing_layout() -> None:
    assert (
        bronze.zip_for_csv(
            "file:/Volumes/c/bronze/landing/binance_csv/BTCUSDT/2024-01/BTCUSDT-trades-2024-01.csv",
            "/Volumes/c/bronze/landing/binance",
        )
        == "/Volumes/c/bronze/landing/binance/BTCUSDT/2024-01/BTCUSDT-trades-2024-01.zip"
    )


def test_archive_moves_processed_files(tmp_path: Path) -> None:
    src_root, dst_root = tmp_path / "csv", tmp_path / "archive"
    f = src_root / "BTCUSDT" / "2024-01" / "BTCUSDT-trades-2024-01.csv"
    f.parent.mkdir(parents=True)
    f.write_text(TRADE)
    moved = bronze.archive_files(
        [f"file:{f}", str(src_root / "missing.csv")], str(src_root), str(dst_root)
    )
    assert moved == [dst_root / "BTCUSDT" / "2024-01" / "BTCUSDT-trades-2024-01.csv"]
    assert not f.exists() and moved[0].read_text() == TRADE


def test_loaded_files_dedupes_and_strips() -> None:
    rows = [{"_source_ref": "file:/a/x.csv"}, {"_source_ref": "file:/a/x.csv"}, "dbfs:/a/y.csv"]
    assert bronze.loaded_files(rows) == ["/a/x.csv", "/a/y.csv"]
