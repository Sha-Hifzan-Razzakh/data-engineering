from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

from e1.replay.dates import add_months, parse_birth_number, parse_yymmdd, shift
from e1.replay.parse import FILES, iter_entity, missing_files, read_asc


def test_parser_reads_every_fixture_file(fixtures_dir: Path) -> None:
    counts = {e: sum(1 for _ in iter_entity(fixtures_dir, e)) for e in FILES}
    assert counts == {
        "district": 2,
        "account": 3,
        "client": 4,
        "disposition": 4,
        "standing_order": 2,
        "transaction": 11,
        "loan": 2,
        "card": 1,
    }
    assert missing_files(fixtures_dir) == []


def test_district_question_marks_are_kept_as_text(fixtures_dir: Path) -> None:
    jesenik = next(r for r in iter_entity(fixtures_dir, "district") if r[0] == 69)
    assert jesenik[11] == "?"  # unemployment 1995
    assert jesenik[14] == "?"  # crimes 1995
    assert jesenik[9] == Decimal("48.4")


def test_transaction_blanks_and_codes_stay_as_received(fixtures_dir: Path) -> None:
    rows = {r[0]: r for r in iter_entity(fixtures_dir, "transaction")}
    interest = rows[108]
    assert interest[4] is None  # no operation on interest credits
    assert interest[7] == "UROK"
    assert rows[104][7] == " "  # blank-with-space k_symbol survives
    assert rows[100][8] is None and rows[100][9] is None  # empty bank/account -> NULL
    assert rows[107][9] == "0"
    assert rows[106][3] == "VYBER"
    assert rows[100][2] == date(2021, 1, 1)  # 1993-01-01 shifted by 28 years


def test_card_issue_date_with_time_part(fixtures_dir: Path) -> None:
    (card,) = list(iter_entity(fixtures_dir, "card"))
    assert card[3] == date(2021, 1, 20)  # "930120 00:00:00" shifted


def test_crlf_and_quotes_parse(fixtures_dir: Path) -> None:
    first = next(read_asc(fixtures_dir / "account.asc"))
    assert first == ["1", "1", "POPLATEK MESICNE", "930101"]


def test_wrong_field_count_is_rejected(tmp_path: Path) -> None:
    bad = tmp_path / "account.asc"
    bad.write_text('"account_id";"district_id";"frequency";"date"\r\n1;1;930101\r\n')
    with pytest.raises(ValueError, match="expected 4 fields"):
        list(read_asc(bad))


def test_shift_keeps_weekday_and_leap_days() -> None:
    day = date(1993, 1, 1)
    while day <= date(1998, 12, 31):
        assert shift(day).weekday() == day.weekday()
        day += timedelta(days=1)
    assert shift(date(1996, 2, 29)) == date(2024, 2, 29)


def test_parse_dates_and_birth_numbers() -> None:
    assert parse_yymmdd("930101") == date(1993, 1, 1)
    assert parse_yymmdd("931107 00:00:00") == date(1993, 11, 7)
    with pytest.raises(ValueError):
        parse_yymmdd("93-01")
    assert parse_birth_number("706213") == (date(1970, 12, 13), "F")
    assert parse_birth_number("450204") == (date(1945, 2, 4), "M")
    assert add_months(date(2021, 1, 31), 1) == date(2021, 2, 28)
    assert add_months(date(2021, 1, 10), 12) == date(2022, 1, 10)
