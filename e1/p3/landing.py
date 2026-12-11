"""Binance spot trade file landing: URLs, period choice, checksum gate and volume paths.

Everything here is pure and typed except :func:`download`, which uses httpx with a small
local retry. Once E1-PR-02 lands, the retry switches to ``de_core.errors.retry``.

Path pattern (binance-public-data): each ZIP sits next to a ``<zip>.CHECKSUM`` file holding
``<sha256>  <file name>``, the format ``sha256sum -c`` reads.
"""

from __future__ import annotations

import hashlib
import io
import re
import time
import zipfile
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import date, timedelta
from enum import StrEnum
from pathlib import Path

import httpx

BASE_URL = "https://data.binance.vision/data/spot"
VOLUME_ROOT = "/Volumes/e1_bank/bronze/landing/binance"
DEFAULT_SYMBOLS: tuple[str, ...] = ("BTCUSDT", "ETHUSDT", "BNBUSDT", "SOLUSDT", "XRPUSDT")
BACKFILL_START = date(2024, 1, 1)

_SYMBOL_RE = re.compile(r"^[A-Z0-9]{5,20}$")
_SHA256_RE = re.compile(r"^[0-9a-fA-F]{64}$")


class Granularity(StrEnum):
    MONTHLY = "monthly"
    DAILY = "daily"


class Mode(StrEnum):
    DAILY = "daily"
    MONTHLY_BACKFILL = "monthly_backfill"


class FileStatus(StrEnum):
    """Values of ``bronze.binance__ingest_log.status``."""

    VERIFIED = "verified"
    CHECKSUM_MISMATCH = "CHECKSUM_MISMATCH"
    MISSING_CHECKSUM = "MISSING_CHECKSUM"
    LOADED = "loaded"


class ChecksumFormatError(ValueError):
    """The .CHECKSUM file does not start with a 64-character hex SHA-256."""


@dataclass(frozen=True)
class TradeFile:
    """One Binance spot trades file for one symbol and one period."""

    symbol: str
    granularity: Granularity
    period: str  # YYYY-MM for monthly, YYYY-MM-DD for daily

    def __post_init__(self) -> None:
        if not _SYMBOL_RE.match(self.symbol):
            raise ValueError(f"symbol must be upper-case letters and digits: {self.symbol!r}")
        expected = (
            r"^\d{4}-\d{2}$" if self.granularity is Granularity.MONTHLY else r"^\d{4}-\d{2}-\d{2}$"
        )
        if not re.match(expected, self.period):
            raise ValueError(f"period {self.period!r} does not match {self.granularity} format")

    @property
    def file_name(self) -> str:
        return f"{self.symbol}-trades-{self.period}.zip"

    @property
    def url(self) -> str:
        return f"{BASE_URL}/{self.granularity}/trades/{self.symbol}/{self.file_name}"

    @property
    def checksum_url(self) -> str:
        return f"{self.url}.CHECKSUM"

    def volume_dir(self, root: str = VOLUME_ROOT) -> str:
        """Target folder in the Unity Catalog volume: ``<root>/<symbol>/<period>/``."""
        return f"{root.rstrip('/')}/{self.symbol}/{self.period}/"

    def volume_path(self, root: str = VOLUME_ROOT) -> str:
        return self.volume_dir(root) + self.file_name


def volume_root(catalog: str = "e1_bank") -> str:
    """Landing folder for a catalog, e.g. ``/Volumes/e1_bank_dev/bronze/landing/binance``."""
    if not re.match(r"^[a-z][a-z0-9_]*$", catalog):
        raise ValueError(f"invalid catalog name: {catalog!r}")
    return f"/Volumes/{catalog}/bronze/landing/binance"


def parse_symbols(value: str | Iterable[str]) -> list[str]:
    """Normalise the ``symbols`` job parameter (comma list): upper case, no duplicates."""
    items = value.split(",") if isinstance(value, str) else list(value)
    seen: list[str] = []
    for raw in items:
        symbol = raw.strip().upper()
        if not symbol:
            continue
        if not _SYMBOL_RE.match(symbol):
            raise ValueError(f"invalid symbol: {raw!r}")
        if symbol not in seen:
            seen.append(symbol)
    if not seen:
        raise ValueError("no symbols given")
    return seen


def _month_starts(start: date, end: date) -> list[date]:
    months: list[date] = []
    current = start.replace(day=1)
    while current <= end:
        months.append(current)
        current = (current.replace(day=28) + timedelta(days=4)).replace(day=1)
    return months


def plan_files(
    symbols: Iterable[str],
    mode: Mode | str,
    today: date,
    backfill_start: date = BACKFILL_START,
    month: str | None = None,
) -> list[TradeFile]:
    """Choose which files a run fetches.

    * ``daily``: yesterday's daily file per symbol.
    * ``monthly_backfill``: one month per run (the spec's quota guard). ``month`` (YYYY-MM)
      picks it; without it, every complete month from ``backfill_start`` to last month.
    """
    mode = Mode(mode)
    symbols = parse_symbols(list(symbols))
    if mode is Mode.DAILY:
        day = (today - timedelta(days=1)).isoformat()
        return [TradeFile(s, Granularity.DAILY, day) for s in symbols]
    if month is not None:
        periods = [month]
    else:
        last_complete = today.replace(day=1) - timedelta(days=1)
        periods = [m.strftime("%Y-%m") for m in _month_starts(backfill_start, last_complete)]
    return [TradeFile(s, Granularity.MONTHLY, p) for p in periods for s in symbols]


def apply_quota(files: list[TradeFile], max_files: int) -> tuple[list[TradeFile], list[TradeFile]]:
    """Split a plan into what this run fetches and what is deferred (quota guard)."""
    if max_files < 1:
        raise ValueError("max_files must be at least 1")
    return files[:max_files], files[max_files:]


def parse_checksum(text: str) -> str:
    """Return the lower-case SHA-256 from ``.CHECKSUM`` content (``<sha256>  <file name>``)."""
    token = text.strip().split(maxsplit=1)[0] if text.strip() else ""
    if not _SHA256_RE.match(token):
        raise ChecksumFormatError(f"not a SHA-256 checksum line: {text[:80]!r}")
    return token.lower()


def sha256_file(path: Path, chunk_size: int = 1 << 20) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(chunk_size), b""):
            digest.update(chunk)
    return digest.hexdigest()


@dataclass(frozen=True)
class Verification:
    status: FileStatus
    checksum_expected: str | None
    checksum_actual: str


def verify_zip(path: Path, checksum_text: str | None) -> Verification:
    """Checksum gate (rule B01): only a matching ZIP is ``verified``."""
    actual = sha256_file(path)
    if checksum_text is None:
        return Verification(FileStatus.MISSING_CHECKSUM, None, actual)
    expected = parse_checksum(checksum_text)
    status = FileStatus.VERIFIED if expected == actual else FileStatus.CHECKSUM_MISMATCH
    return Verification(status, expected, actual)


@dataclass(frozen=True)
class ZipStats:
    """What the landing task records about a verified ZIP before Auto Loader reads it."""

    line_count: int
    time_unit: str | None  # "ms" or "us"; None for an empty file
    has_header: bool


MICROSECOND_THRESHOLD = 10**15  # spot files from 2025-01-01 carry microseconds


def time_unit_of(epoch_value: int) -> str:
    """Rule shared with silver: values of 10^15 or more are microseconds, else milliseconds."""
    return "us" if epoch_value >= MICROSECOND_THRESHOLD else "ms"


def inspect_trades_zip(path: Path) -> ZipStats:
    """Count data lines and detect the time unit from the first data line (5th column)."""
    with zipfile.ZipFile(path) as archive:
        members = [n for n in archive.namelist() if n.endswith(".csv")]
        if len(members) != 1:
            raise ValueError(f"{path.name}: expected one CSV inside, found {len(members)}")
        with archive.open(members[0]) as raw:
            text = io.TextIOWrapper(raw, encoding="utf-8")
            first = text.readline()
            if not first.strip():
                return ZipStats(0, None, False)
            fields = first.strip().split(",")
            has_header = not fields[0].strip().isdigit()
            count = 0 if has_header else 1
            first_data = None if has_header else fields
            for line in text:
                if line.strip():
                    count += 1
                    if first_data is None:
                        first_data = line.strip().split(",")
    unit = time_unit_of(int(first_data[4])) if first_data and len(first_data) > 4 else None
    return ZipStats(count, unit, has_header)


class DownloadError(RuntimeError):
    """A download failed after all retries, or with a non-retryable status."""


_RETRYABLE_STATUS = {429, 500, 502, 503, 504}


def download(
    url: str,
    client: httpx.Client,
    max_attempts: int = 4,
    base_delay: float = 2.0,
    sleep: Callable[[float], None] = time.sleep,
) -> bytes | None:
    """GET ``url`` with exponential backoff on 429/5xx and transport errors.

    Returns ``None`` for 404 (file not published yet). Local retry until E1-PR-02 provides
    ``de_core.errors.retry``.
    """
    for attempt in range(1, max_attempts + 1):
        try:
            response = client.get(url)
        except httpx.TransportError as exc:
            if attempt == max_attempts:
                raise DownloadError(f"{url}: {exc}") from exc
        else:
            if response.status_code == 404:
                return None
            if response.status_code < 400:
                return response.content
            if response.status_code not in _RETRYABLE_STATUS or attempt == max_attempts:
                raise DownloadError(f"{url}: HTTP {response.status_code}")
        sleep(base_delay * 2 ** (attempt - 1))
    raise DownloadError(f"{url}: retries exhausted")  # pragma: no cover
