"""Figure extraction and support (SPEC 7.4)."""

from __future__ import annotations

from decimal import Decimal

import pytest

from de_assist.answer.figures import check_figures, extract_figures
from de_assist.types import Claim, label_evidence

from .conftest import doc, evidence, mart, query


def norms(text: str) -> list[str]:
    return [f.norm for f in extract_figures(text)]


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("P1 ran 12 times", ["12"]),
        ("success rate 91.67%", ["91.67%"]),
        ("45 percent of rows", ["45%"]),
        ("closing balance AED 1,234,567.50", ["1234567.50"]),
        ("1,234.5 AED in credits", ["1234.5"]),
        ("USD 12 and $7", ["12", "7"]),
        ("fell -3.2% while debits rose +4", ["-3.2%", "4"]),
        ("a change of \u22124.5", ["-4.5"]),
        ("assets of AED 1.2M and 3 bn", ["1.2M", "3B"]),
        ("run 123 failed at step 4", ["123", "4"]),
        ("between 5-10 rows", ["5", "10"]),
    ],
)
def test_extracts_numbers_in_many_formats(text: str, expected: list[str]) -> None:
    assert norms(text) == expected


@pytest.mark.parametrize(
    "text",
    [
        "on 2026-12-18",
        "at 2026-12-18T06:00:00+00:00",
        "at 2026-12-18 06:00:00Z",
        "at 06:00 UTC",
        "at 9:30 pm",
        "on 18 Dec 2026",
        "on 18th December",
        "on Dec 18, 2026",
        "in December 2026",
        "in 2026-12",
        "for Q3 2026 and 2026Q3 and 2026 Q4",
        "since 2025",
        "on 18/12/2026",
        "labels [D1] and [D2, M1] and S3",
        "pipelines P1 and e1_berka_daily",
        "version 1.2.3",
    ],
)
def test_dates_labels_and_identifiers_are_not_figures(text: str) -> None:
    assert norms(text) == []


def test_figure_keeps_its_printed_precision() -> None:
    (f,) = extract_figures("AED 1,234.50")
    assert (f.value, f.decimals, f.percent) == (Decimal("1234.50"), 2, False)
    assert f.text == "AED 1,234.50"


def _check(text: str, sources: tuple[str, ...]):  # type: ignore[no-untyped-def]
    return check_figures([Claim(text, sources)], evidence())


def test_d_cell_match_with_rounding() -> None:
    r = _check("Run 103 took 1250.3 s, run 102 took 3 s", ("D1",))
    assert r.ok
    found = [c.found_in for c in r.checks]
    assert found == [
        {"label": "D1", "row": 2, "column": "run_id"},
        {"label": "D1", "row": 2, "column": "duration_s"},
        {"label": "D1", "row": 1, "column": "run_id"},
        {"label": "D1", "row": 1, "column": "duration_s"},
    ]
    assert r.claims[0].issues == ()


def test_more_precision_than_the_cell_is_unsupported() -> None:
    r = _check("Run 103 took 1250.253 s", ("D1",))
    assert not r.ok
    assert r.claims[0].issues == ("unsupported_figure:1250.253",)


def test_m_cell_match_percent_and_unsigned_negative() -> None:
    r = _check("P1 succeeded 91.7% of 4 runs, down 3.25 points", ("M1",))
    assert r.ok
    assert [c.found_in["column"] for c in r.checks if c.found_in] == [
        "success_rate",
        "runs",
        "change_pct",
    ]


def test_signed_figure_must_match_the_sign() -> None:
    assert _check("change was -3.25", ("M1",)).ok
    assert not _check("change was +3.25", ("M1",)).ok


def test_percentages_compare_as_is() -> None:
    m = mart(rows=(("P1", "2026-12-21", 4, 0.9167, "0"),))
    r = check_figures([Claim("success rate 91.67%", ("M1",))], label_evidence(marts=[m]))
    assert not r.ok  # a 0-1 fraction is not scaled to a percentage


def test_s_text_match() -> None:
    r = _check("It retries 3 times", ("S1",))
    assert r.ok and r.checks[0].found_in == {"label": "S1", "row": None, "column": None}
    assert not _check("It retries 5 times", ("S1",)).ok


def test_params_and_row_count_count_as_cells() -> None:
    q = query(rows=((101, "P1", "succeeded", 12.5), (102, "P1", "failed", 4.0)))
    r = check_figures([Claim("In the last 7 days P1 had 2 runs", ("D1",))], label_evidence([q]))
    assert r.ok
    assert [c.found_in["column"] for c in r.checks if c.found_in] == ["params.days", "row_count"]


def test_only_cited_evidence_supports_and_elsewhere_is_reported() -> None:
    r = _check("success rate 91.67%", ("D1",))
    assert not r.ok
    (c,) = r.checks
    assert c.found_in is None and c.found_elsewhere == "M1"
    assert r.claims[0].issues == ("unsupported_figure:91.67%",)


def test_rows_beyond_the_prompt_are_not_support() -> None:
    ev = evidence()
    claim = Claim("run 103", ("D1",))
    assert check_figures([claim], ev, prompt_rows=3).ok
    assert not check_figures([claim], ev, prompt_rows=2).ok


def test_numeric_strings_in_cells_are_numbers() -> None:
    q = query(columns=("closing_balance_aed",), rows=(("1234567.5",),), params={})
    r = check_figures([Claim("AED 1.23M", ("D1",))], label_evidence([q]))
    assert r.ok


def test_answer_text_figures_are_checked_too() -> None:
    claims = [Claim("P1 had 3 runs", ("D1",))]
    r = check_figures(
        claims, evidence(), answer_text="P1 had 3 runs, 99 of them late.", used_labels=("D1",)
    )
    assert [(c.norm, c.claim, c.supported) for c in r.checks] == [
        ("3", 0, True),
        ("99", None, False),
    ]
    assert not r.ok
    assert r.claims[0].issues == ()


def test_doc_figures_need_a_cited_doc() -> None:
    ev = label_evidence(docs=[doc("Allow 2 retries.")])
    assert not check_figures([Claim("2 retries", ("S2",))], ev).ok
