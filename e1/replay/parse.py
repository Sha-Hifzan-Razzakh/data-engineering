"""Stream the eight Berka ``.asc`` files as typed rows ready for ``COPY``.

The files are semicolon-delimited with quoted strings, CRLF line endings and a header row.
Values stay as the bank's system would hold them (Czech codes, ``?`` in two district cells);
only dates are parsed and shifted. Every reader is a generator, so the 69 MB transaction file
never sits in memory.
"""

from __future__ import annotations

import csv
from collections.abc import Iterator
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path

from e1.replay.dates import parse_yymmdd, shift

ENCODING = "cp1250"  # Czech code page; the published files are plain ASCII, a subset of it.

Row = tuple[object, ...]


@dataclass(frozen=True)
class BerkaFile:
    """One Berka file and the replay staging table it loads into."""

    name: str
    table: str
    columns: tuple[str, ...]


FILES: dict[str, BerkaFile] = {
    "district": BerkaFile(
        "district.asc",
        "replay.district",
        (
            "district_id",
            "name",
            "region",
            "inhabitants",
            "munis_lt_500",
            "munis_500_1999",
            "munis_2000_9999",
            "munis_ge_10000",
            "cities",
            "urban_ratio",
            "avg_salary",
            "unemp_rate_95",
            "unemp_rate_96",
            "entrepreneurs_per_1000",
            "crimes_95",
            "crimes_96",
        ),
    ),
    "account": BerkaFile(
        "account.asc", "replay.account", ("account_id", "district_id", "frequency", "opened_date")
    ),
    "client": BerkaFile(
        "client.asc", "replay.client", ("client_id", "birth_number", "district_id")
    ),
    "disposition": BerkaFile(
        "disp.asc", "replay.disposition", ("disp_id", "client_id", "account_id", "type")
    ),
    "standing_order": BerkaFile(
        "order.asc",
        "replay.standing_order",
        ("order_id", "account_id", "bank_to", "account_to", "amount", "k_symbol"),
    ),
    "transaction": BerkaFile(
        "trans.asc",
        "replay.transaction",
        (
            "trans_id",
            "account_id",
            "trans_date",
            "type",
            "operation",
            "amount",
            "balance",
            "k_symbol",
            "bank",
            "account",
        ),
    ),
    "loan": BerkaFile(
        "loan.asc",
        "replay.loan",
        ("loan_id", "account_id", "granted_date", "amount", "duration", "payments", "final_status"),
    ),
    "card": BerkaFile("card.asc", "replay.card", ("card_id", "disp_id", "type", "issued_date")),
}


def read_asc(path: Path, encoding: str = ENCODING) -> Iterator[list[str]]:
    """Yield the data rows of a Berka file (header skipped) as lists of strings."""
    with path.open(newline="", encoding=encoding) as handle:
        reader = csv.reader(handle, delimiter=";", quotechar='"')
        header = next(reader, None)
        if header is None:
            return
        width = len(header)
        for line_no, row in enumerate(reader, start=2):
            if not row:
                continue
            if len(row) != width:
                raise ValueError(f"{path.name}:{line_no}: expected {width} fields, got {len(row)}")
            yield row


def _null(value: str) -> str | None:
    """Empty field -> NULL (for optional columns such as bank and account)."""
    return value if value != "" else None


def _rows_district(rows: Iterator[list[str]]) -> Iterator[Row]:
    for r in rows:
        yield (
            int(r[0]),
            r[1],
            r[2],
            int(r[3]),
            int(r[4]),
            int(r[5]),
            int(r[6]),
            int(r[7]),
            int(r[8]),
            Decimal(r[9]),
            int(r[10]),
            r[11],  # unemployment 1995: text, holds '?' once
            Decimal(r[12]),
            int(r[13]),
            r[14],  # crimes 1995: text, holds '?' once
            int(r[15]),
        )


def _rows_account(rows: Iterator[list[str]]) -> Iterator[Row]:
    for r in rows:
        yield int(r[0]), int(r[1]), r[2], shift(parse_yymmdd(r[3]))


def _rows_client(rows: Iterator[list[str]]) -> Iterator[Row]:
    for r in rows:
        yield int(r[0]), r[1].strip().zfill(6), int(r[2])


def _rows_disposition(rows: Iterator[list[str]]) -> Iterator[Row]:
    for r in rows:
        yield int(r[0]), int(r[1]), int(r[2]), r[3]


def _rows_standing_order(rows: Iterator[list[str]]) -> Iterator[Row]:
    for r in rows:
        yield int(r[0]), int(r[1]), r[2], r[3], Decimal(r[4]), r[5]


def _rows_transaction(rows: Iterator[list[str]]) -> Iterator[Row]:
    for r in rows:
        yield (
            int(r[0]),
            int(r[1]),
            shift(parse_yymmdd(r[2])),
            r[3],
            _null(r[4]),  # interest credits carry no operation
            Decimal(r[5]),
            Decimal(r[6]),
            r[7],  # k_symbol kept as received: '' and ' ' both occur
            _null(r[8]),
            _null(r[9]),
        )


def _rows_loan(rows: Iterator[list[str]]) -> Iterator[Row]:
    for r in rows:
        yield (
            int(r[0]),
            int(r[1]),
            shift(parse_yymmdd(r[2])),
            Decimal(r[3]),
            int(r[4]),
            Decimal(r[5]),
            r[6],
        )


def _rows_card(rows: Iterator[list[str]]) -> Iterator[Row]:
    for r in rows:
        yield int(r[0]), int(r[1]), r[2], shift(parse_yymmdd(r[3]))


_CONVERTERS = {
    "district": _rows_district,
    "account": _rows_account,
    "client": _rows_client,
    "disposition": _rows_disposition,
    "standing_order": _rows_standing_order,
    "transaction": _rows_transaction,
    "loan": _rows_loan,
    "card": _rows_card,
}


def iter_entity(data_dir: Path, entity: str) -> Iterator[Row]:
    """Typed, date-shifted rows for one entity, in file order."""
    spec = FILES[entity]
    return _CONVERTERS[entity](read_asc(data_dir / spec.name))


def missing_files(data_dir: Path) -> list[str]:
    """Names of expected Berka files that are not in ``data_dir``."""
    return [f.name for f in FILES.values() if not (data_dir / f.name).is_file()]
