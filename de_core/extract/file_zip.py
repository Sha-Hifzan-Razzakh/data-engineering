"""Bulk file source: a CSV, optionally inside a ZIP, read row by row.

Used for first loads from a published full extract (CFPB ``complaints.csv.zip``). A URL is
streamed to a temporary file in chunks, then the CSV member is read through a text wrapper,
so neither the download nor the file is ever held in memory as a whole.
"""

from __future__ import annotations

import csv
import io
import os
import tempfile
import zipfile
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass, field
from pathlib import Path

import httpx

from de_core.errors import PermanentSourceError
from de_core.extract.base import BaseSource, Record, register_source
from de_core.extract.fields import normalise_header
from de_core.extract.http_json import ExtractStats, raise_for_status

#: Bulk files have very long free-text fields (complaint narratives).
csv.field_size_limit(min(2**31 - 1, 1 << 30))


@register_source("file")
@dataclass(kw_only=True)
class ZipCsvSource(BaseSource):
    """Rows of a CSV file (``member`` inside a ZIP when the file is a ZIP).

    ``url`` downloads the file; ``path`` reads a local one. Headers become snake_case;
    ``record_transform`` then renames fields to canonical names.
    """

    url: str | None = None
    path: str | Path | None = None
    member: str | None = None
    encoding: str = "utf-8"
    delimiter: str = ","
    transport: httpx.BaseTransport | None = None
    timeout: float = 300.0
    chunk_size: int = 1 << 20
    record_transform: Callable[[Record], Record] | None = None
    stats: ExtractStats = field(default_factory=ExtractStats, init=False)

    #: ``ctl.reconciliation`` layer for the file's own row count.
    reconciliation_layer = "file"

    def __post_init__(self) -> None:
        if (self.url is None) == (self.path is None):
            raise ValueError("give exactly one of url or path")

    @property
    def source_ref(self) -> str:
        where = self.url or str(self.path)
        return f"{where}#{self.member}" if self.member else where

    def _download(self, target: Path) -> None:
        assert self.url is not None
        with (
            httpx.Client(
                transport=self.transport, timeout=self.timeout, follow_redirects=True
            ) as client,
            client.stream("GET", self.url) as response,
        ):
            raise_for_status(response)
            self.stats.http_calls += 1
            with target.open("wb") as out:
                for chunk in response.iter_bytes(self.chunk_size):
                    out.write(chunk)

    def _rows(self, file: Path) -> Iterator[Record]:
        if zipfile.is_zipfile(file):
            with zipfile.ZipFile(file) as archive:
                names = [n for n in archive.namelist() if not n.endswith("/")]
                member = self.member or (names[0] if len(names) == 1 else None)
                if member is None or member not in names:
                    raise PermanentSourceError(
                        f"{self.source_ref}: member {self.member!r} not in archive {names}"
                    )
                with archive.open(member) as raw:
                    yield from self._read_csv(
                        io.TextIOWrapper(raw, encoding=self.encoding, newline="")
                    )
        else:
            with file.open(encoding=self.encoding, newline="") as handle:
                yield from self._read_csv(handle)

    def _read_csv(self, text: Iterable[str]) -> Iterator[Record]:
        reader = csv.reader(text, delimiter=self.delimiter)
        try:
            header = [normalise_header(h) for h in next(reader)]
        except StopIteration:
            return
        for row in reader:
            if not any(cell.strip() for cell in row):
                continue
            yield dict(zip(header, row, strict=False))

    def read(self) -> Iterator[Record]:
        """Stream every data row as a dict keyed by snake_case header."""
        self.stats = ExtractStats()
        if self.path is not None:
            rows = self._rows(Path(self.path))
            yield from self._count(rows)
            return
        fd, name = tempfile.mkstemp(prefix="de_core_bulk_", suffix=".download")
        os.close(fd)
        tmp = Path(name)
        try:
            self._download(tmp)
            yield from self._count(self._rows(tmp))
        finally:
            tmp.unlink(missing_ok=True)

    def _count(self, rows: Iterator[Record]) -> Iterator[Record]:
        for raw in rows:
            self.stats.raw_records += 1
            record = self.record_transform(raw) if self.record_transform else raw
            self.stats.records += 1
            yield record
        self.stats.source_reported_total = self.stats.records
