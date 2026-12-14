"""PII detectors, column findings and tag drift."""

from __future__ import annotations

import pytest

from e1.catalog.columns import TABLES
from e1.governance.pii_scan import (
    BIRTH_NUMBER,
    CARD_NUMBER,
    EMAIL,
    EMIRATES_ID,
    IBAN,
    PHONE,
    drift_blocks,
    iban_valid,
    luhn_valid,
    scan_column,
    scan_values,
    tag_drift,
)


def test_luhn() -> None:
    assert luhn_valid("4111111111111111")
    assert not luhn_valid("4111111111111112")


@pytest.mark.parametrize(
    "text", ["card 4111 1111 1111 1111 used", "5500-0000-0000-0004", "378282246310005"]
)
def test_card_numbers_detected(text: str) -> None:
    assert CARD_NUMBER.matches(text)


@pytest.mark.parametrize("text", ["4111 1111 1111 1112", "order 123456789012", "1056320"])
def test_non_luhn_or_short_numbers_ignored(text: str) -> None:
    assert not CARD_NUMBER.matches(text)


@pytest.mark.parametrize(
    "text",
    [
        "call +971 50 123 4567",
        "mobile 0501234567",
        "00971-55-765-4321",
        "office 04 123 4567",
        "+44 20 7946 0958",
    ],
)
def test_phones_detected_including_uae(text: str) -> None:
    assert PHONE.matches(text)


@pytest.mark.parametrize(
    "text",
    [
        "I called XXXX on XX/XX/2019 about account XXXX XXXX XXXX 1234",
        "(XXX) XXX-XXXX",
        "amount 12345.67 czk",
        "",
    ],
)
def test_cfpb_placeholders_and_plain_numbers_ignored(text: str) -> None:
    for det in (PHONE, CARD_NUMBER, EMAIL, IBAN, EMIRATES_ID):
        assert not det.matches(text), det.name


def test_email_detected() -> None:
    assert EMAIL.matches("contact a.khan@example.ae please")
    assert not EMAIL.matches("contact XXXX@XXXX")


def test_iban_checksum() -> None:
    assert iban_valid("AE070331234567890123456")
    assert iban_valid("GB82 WEST 1234 5698 7654 32")
    assert not iban_valid("AE070331234567890123457")
    assert IBAN.matches("pay AE070331234567890123456 today")
    assert not IBAN.matches("pay AE070331234567890123457 today")


def test_emirates_id_pattern() -> None:
    assert EMIRATES_ID.matches("EID 784-1985-1234567-1")
    assert EMIRATES_ID.matches("784198512345671")
    assert not EMIRATES_ID.matches("785-1985-1234567-1")


def test_birth_number_is_opt_in_and_checks_month() -> None:
    assert BIRTH_NUMBER.matches("706213")  # month 62 = December, female
    assert not BIRTH_NUMBER.matches("706313")  # month 63 does not exist
    assert all(r.detector != "birth_number" for r in scan_values(["706213"]))


def test_scan_values_counts_rows_once_per_detector() -> None:
    results = {r.detector: r for r in scan_values(["a@b.com a@c.com", None, "x", "d@e.org"])}
    assert results["email"].sample_rows == 4
    assert results["email"].match_rows == 2
    assert results["email"].match_rate == pytest.approx(0.5)


def test_untagged_pii_flagged_above_threshold() -> None:
    values = ["+971 50 123 4567"] * 10 + ["none"] * 90
    scan = scan_column("silver.transaction", "operation_en", values, "internal")
    assert scan.finding == "untagged_pii"
    assert scan.flagged_detectors == ("phone",)


def test_below_threshold_is_ok() -> None:
    values = ["a@b.com"] + ["none"] * 99
    assert scan_column("silver.code_map", "english", values, "internal").finding == "ok"


def test_residual_pii_in_scrubbed_free_text() -> None:
    values = ["XXXX called me", "my email is a@b.com"] + ["XXXX"] * 98
    scan = scan_column("silver.complaint", "narrative", values, "pii", scrubbed=True)
    assert scan.finding == "residual_pii"
    clean = scan_column("silver.complaint", "narrative", ["XXXX"] * 50, "pii", scrubbed=True)
    assert clean.finding == "ok"


def _live() -> list[tuple[str, str]]:
    return [(t.fqn, c.name) for t in TABLES for c in t.columns]


def _tags() -> dict[tuple[str, str], str]:
    return {(t.fqn, c.name): c.classification for t in TABLES for c in t.columns}


def test_tag_drift_clean_when_live_matches_catalog() -> None:
    assert tag_drift(_live(), _tags()) == []


def test_unknown_column_fails_tag_drift() -> None:
    items = tag_drift([*_live(), ("gold.dim_client", "email")], _tags())
    assert [(i.kind, i.column) for i in items] == [("unknown_column", "email")]
    assert drift_blocks(items)


def test_unknown_table_and_tag_mismatch_block() -> None:
    tags = _tags()
    tags[("gold.dim_client", "birth_date")] = "internal"
    items = tag_drift([*_live(), ("gold.shadow", "x")], tags)
    kinds = sorted(i.kind for i in items)
    assert kinds == ["tag_mismatch", "unknown_table"]
    assert drift_blocks(items)


def test_missing_column_reported_but_not_blocking() -> None:
    live = [p for p in _live() if p != ("gold.fact_loan", "is_problem")]
    items = tag_drift(live, None)
    assert [(i.kind, i.column) for i in items] == [("missing_column", "is_problem")]
    assert not drift_blocks(items)


def test_other_schemas_ignored() -> None:
    assert tag_drift([*_live(), ("bronze.berka__client", "birth_number")]) == []
