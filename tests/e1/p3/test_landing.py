"""E1-PR-20 tests: URLs, checksum gate, period choice, quota guard. No Spark, no network."""

from __future__ import annotations

import hashlib
import zipfile
from datetime import date
from pathlib import Path

import httpx
import pytest

from e1.p3 import landing
from e1.p3.landing import FileStatus, Granularity, TradeFile


def _zip(tmp_path: Path, name: str, lines: list[str]) -> Path:
    path = tmp_path / name
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr(name.replace(".zip", ".csv"), "\n".join(lines) + "\n")
    return path


def _checksum_text(path: Path) -> str:
    return f"{hashlib.sha256(path.read_bytes()).hexdigest()}  {path.name}\n"


TRADE_MS = "12345,42000.10,0.0010,42.0001,1704067200123,True,True"
TRADE_US = "98765,93000.00,0.0020,186.0000,1735689600123456,False,True"


def test_monthly_and_daily_urls() -> None:
    monthly = TradeFile("BTCUSDT", Granularity.MONTHLY, "2024-01")
    assert monthly.url == (
        "https://data.binance.vision/data/spot/monthly/trades/BTCUSDT/BTCUSDT-trades-2024-01.zip"
    )
    assert monthly.checksum_url == monthly.url + ".CHECKSUM"
    daily = TradeFile("ETHUSDT", Granularity.DAILY, "2026-12-10")
    assert daily.url.endswith("/spot/daily/trades/ETHUSDT/ETHUSDT-trades-2026-12-10.zip")


def test_volume_paths() -> None:
    f = TradeFile("SOLUSDT", Granularity.DAILY, "2026-12-10")
    assert f.volume_dir() == "/Volumes/e1_bank/bronze/landing/binance/SOLUSDT/2026-12-10/"
    root = landing.volume_root("e1_bank_dev")
    assert f.volume_path(root) == (
        "/Volumes/e1_bank_dev/bronze/landing/binance/SOLUSDT/2026-12-10/SOLUSDT-trades-2026-12-10.zip"
    )
    with pytest.raises(ValueError):
        landing.volume_root("Bad-Catalog")


def test_invalid_trade_file_rejected() -> None:
    with pytest.raises(ValueError):
        TradeFile("btcusdt", Granularity.MONTHLY, "2024-01")
    with pytest.raises(ValueError):
        TradeFile("BTCUSDT", Granularity.MONTHLY, "2024-01-05")


def test_parse_symbols_normalises_and_dedups() -> None:
    assert landing.parse_symbols(" btcusdt, ETHUSDT,,btcusdt ") == ["BTCUSDT", "ETHUSDT"]
    with pytest.raises(ValueError):
        landing.parse_symbols(" , ")
    with pytest.raises(ValueError):
        landing.parse_symbols("BTC-USD")


def test_checksum_parsing() -> None:
    digest = "A" * 64
    assert landing.parse_checksum(f"{digest}  BTCUSDT-trades-2024-01.zip\n") == "a" * 64
    with pytest.raises(landing.ChecksumFormatError):
        landing.parse_checksum("not-a-checksum file.zip")
    with pytest.raises(landing.ChecksumFormatError):
        landing.parse_checksum("")


def test_verified_zip_passes(tmp_path: Path) -> None:
    path = _zip(tmp_path, "BTCUSDT-trades-2024-01.zip", [TRADE_MS])
    result = landing.verify_zip(path, _checksum_text(path))
    assert result.status is FileStatus.VERIFIED
    assert result.checksum_expected == result.checksum_actual


def test_tampered_zip_rejected(tmp_path: Path) -> None:
    path = _zip(tmp_path, "BTCUSDT-trades-2024-01.zip", [TRADE_MS])
    checksum = _checksum_text(path)
    path.write_bytes(path.read_bytes() + b"tampered")
    result = landing.verify_zip(path, checksum)
    assert result.status is FileStatus.CHECKSUM_MISMATCH
    assert result.checksum_expected != result.checksum_actual


def test_missing_checksum_flagged(tmp_path: Path) -> None:
    path = _zip(tmp_path, "BTCUSDT-trades-2024-01.zip", [TRADE_MS])
    assert landing.verify_zip(path, None).status is FileStatus.MISSING_CHECKSUM


def test_daily_mode_picks_yesterday() -> None:
    files = landing.plan_files(["BTCUSDT", "ETHUSDT"], "daily", today=date(2026, 12, 11))
    assert [f.file_name for f in files] == [
        "BTCUSDT-trades-2026-12-10.zip",
        "ETHUSDT-trades-2026-12-10.zip",
    ]


def test_monthly_backfill_covers_complete_months() -> None:
    files = landing.plan_files(
        ["BTCUSDT"], "monthly_backfill", today=date(2024, 4, 15), backfill_start=date(2024, 1, 1)
    )
    assert [f.period for f in files] == ["2024-01", "2024-02", "2024-03"]


def test_monthly_backfill_single_month() -> None:
    files = landing.plan_files(
        ["BTCUSDT", "XRPUSDT"], "monthly_backfill", date(2026, 12, 11), month="2025-06"
    )
    assert {(f.symbol, f.period) for f in files} == {("BTCUSDT", "2025-06"), ("XRPUSDT", "2025-06")}


def test_quota_guard_defers_the_rest() -> None:
    files = landing.plan_files(["BTCUSDT"], "monthly_backfill", date(2025, 1, 15), date(2024, 1, 1))
    batch, deferred = landing.apply_quota(files, 5)
    assert len(batch) == 5 and len(deferred) == 7
    with pytest.raises(ValueError):
        landing.apply_quota(files, 0)


def test_time_unit_rule() -> None:
    assert landing.time_unit_of(1704067200123) == "ms"
    assert landing.time_unit_of(1735689600123456) == "us"


def test_inspect_zip_counts_lines_and_detects_units(tmp_path: Path) -> None:
    ms = landing.inspect_trades_zip(_zip(tmp_path, "A-trades-2024-01.zip", [TRADE_MS, TRADE_MS]))
    assert (ms.line_count, ms.time_unit, ms.has_header) == (2, "ms", False)
    header = "id,price,qty,quote_qty,time,is_buyer_maker,is_best_match"
    us = landing.inspect_trades_zip(_zip(tmp_path, "B-trades-2025-01.zip", [header, TRADE_US]))
    assert (us.line_count, us.time_unit, us.has_header) == (1, "us", True)


def test_download_retries_then_succeeds() -> None:
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        return httpx.Response(503) if calls["n"] < 3 else httpx.Response(200, content=b"zip")

    waits: list[float] = []
    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        assert landing.download("https://x/a.zip", client, sleep=waits.append) == b"zip"
    assert waits == [2.0, 4.0]


def test_download_404_means_not_published() -> None:
    with httpx.Client(transport=httpx.MockTransport(lambda r: httpx.Response(404))) as client:
        assert landing.download("https://x/a.zip", client, sleep=lambda _: None) is None


def test_download_permanent_error_fails_fast() -> None:
    waits: list[float] = []
    transport = httpx.MockTransport(lambda r: httpx.Response(403))
    with httpx.Client(transport=transport) as client, pytest.raises(landing.DownloadError):
        landing.download("https://x/a.zip", client, sleep=waits.append)
    assert waits == []


def _load_task_module():  # type: ignore[no-untyped-def]
    import importlib.util

    path = Path(__file__).resolve().parents[3] / "spark/e1_p3/src/01_download_verify.py"
    spec = importlib.util.spec_from_file_location("download_verify", path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_task_places_only_verified_files(tmp_path: Path) -> None:
    task = _load_task_module()
    good = _zip(tmp_path, "BTCUSDT-trades-2024-01.zip", [TRADE_MS])
    good_sum = _checksum_text(good).encode()
    bad_sum = ("0" * 64 + "  ETHUSDT-trades-2024-01.zip\n").encode()

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url.endswith(".CHECKSUM"):
            return httpx.Response(200, content=good_sum if "BTCUSDT" in url else bad_sum)
        return httpx.Response(200, content=good.read_bytes())

    root = str(tmp_path / "volume")
    work = tmp_path / "work"
    work.mkdir()
    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        ok = task.land_one(TradeFile("BTCUSDT", Granularity.MONTHLY, "2024-01"), client, root, work)
        bad = task.land_one(
            TradeFile("ETHUSDT", Granularity.MONTHLY, "2024-01"), client, root, work
        )
    assert ok["status"] == "verified" and ok["line_count"] == 1 and ok["time_unit"] == "ms"
    assert Path(root, "BTCUSDT/2024-01/BTCUSDT-trades-2024-01.zip").exists()
    assert bad["status"] == "CHECKSUM_MISMATCH"
    assert not Path(root, "ETHUSDT").exists()
    assert not list(Path(root).rglob(".*.tmp"))
