"""Survivorship choices, tolerance and the SCD Type 2 diff, without a database."""

from __future__ import annotations

import datetime as dt

from e1.p5 import scd2
from e1.p5.golden import DEVELOPER, Successor, counterparty_spec, resolve_successors
from e1.p5.survivorship import (
    ATTRIBUTES,
    SourceRecord,
    audit_rows,
    choose,
    normalise_status,
    same_value,
    survive,
)
from tests.e1.p5.match_fixtures import WELLS_LEI, std

FDIC = SourceRecord(
    "fdic",
    "3511",
    name="Wells Fargo Bank, National Association",
    country="US",
    region="SD",
    city="SIOUX FALLS",
    entity_status="active",
    fdic_cert=3511,
)
GLEIF = SourceRecord(
    "gleif",
    WELLS_LEI,
    name="WELLS FARGO BANK, NATIONAL ASSOCIATION",
    other_names=("Wells Fargo Bank, N.A.",),
    country="US",
    region="SD",
    city="SIOUX FALLS",
    entity_status="inactive",
    lei=WELLS_LEI,
    parent_lei="PBLD0EJDB5FWOLXP3B76",
)
CFPB = SourceRecord("cfpb", "WELLS FARGO & COMPANY", name="WELLS FARGO & COMPANY", country="US")


def test_priority_per_attribute() -> None:
    g = survive("CP00000001", [CFPB, FDIC, GLEIF], std())
    assert g.decision("legal_name").source == "gleif"  # GLEIF > FDIC > CFPB
    assert g.decision("city").source == "gleif"
    assert g.entity_status == "active"  # FDIC > GLEIF for status
    assert g.decision("entity_status").source == "fdic"
    assert g.parent_lei == "PBLD0EJDB5FWOLXP3B76"
    assert g.sources == ("cfpb", "fdic", "gleif") and g.source_record_count == 3
    assert g.lei == WELLS_LEI and g.fdic_cert == 3511 and g.is_bank
    assert "WELLS FARGO & COMPANY" in g.aliases
    assert [d.attribute for d in g.decisions] == list(ATTRIBUTES)


def test_fallback_and_ties() -> None:
    # Without GLEIF, FDIC supplies the name; without a city anywhere, city is None.
    g = survive("CP00000001", [CFPB, FDIC], std())
    assert g.legal_name == FDIC.name
    only_cfpb = survive("CP00000002", [CFPB], std())
    assert only_cfpb.city is None and only_cfpb.entity_status == "unknown"
    # Two records of one source: the lowest key wins, whatever the input order.
    a = SourceRecord("cfpb", "A BANK", name="A Bank")
    b = SourceRecord("cfpb", "B BANK", name="B Bank")
    assert choose("legal_name", [b, a]).source_key == "A BANK"
    decision = choose("legal_name", [b, a])
    assert [c["source_key"] for c in decision.candidates] == ["A BANK", "B BANK"]


def test_status_and_tolerance() -> None:
    assert normalise_status(True) == "active"
    assert normalise_status(False) == "inactive"
    assert normalise_status("ACTIVE") == "active"
    assert normalise_status("NULL") is None and normalise_status(None) is None
    s = std()
    assert same_value("legal_name", "Wells Fargo Bank, N.A.", "WELLS FARGO BANK NA", s)
    assert not same_value("legal_name", "Wells Fargo Bank", "Wells Fargo Bank Dubai", s)
    assert same_value("city", "Sioux  Falls", "SIOUX FALLS", s)
    assert not same_value("city", None, "SIOUX FALLS", s)


def test_audit_first_run_everything_then_changes_only() -> None:
    s = std()
    golden = {"CP00000001": survive("CP00000001", [FDIC, GLEIF], s)}
    first = audit_rows(golden, {}, s)
    assert sorted(d.attribute for _, d in first) == sorted(ATTRIBUTES)
    last = {("CP00000001", d.attribute): d.value for _, d in first}
    assert audit_rows(golden, last, s) == []
    # A cosmetic difference is not audited; a real one is.
    last[("CP00000001", "legal_name")] = "Wells Fargo Bank, N.A."
    assert audit_rows(golden, last, s) == []
    last[("CP00000001", "city")] = "CHARLOTTE"
    assert [d.attribute for _, d in audit_rows(golden, last, s)] == ["city"]


def test_scd2_diff() -> None:
    spec = counterparty_spec(std())
    current = {
        "legal_name": "WELLS FARGO BANK, NATIONAL ASSOCIATION",
        "city": "SIOUX FALLS",
        "entity_status": "active",
        "sources": ["fdic", "gleif"],
    }
    assert scd2.diff(spec, None, current).kind == "new"
    same = scd2.diff(spec, current, {**current, "legal_name": "Wells Fargo Bank, N.A."})
    assert same.kind == "none"  # tolerance keeps the current value
    assert same.values["legal_name"] == current["legal_name"]
    assert scd2.diff(spec, current, {**current, "sources": ["gleif", "fdic"]}).kind == "none"
    in_place = scd2.diff(spec, current, {**current, "sources": ["cfpb", "fdic", "gleif"]})
    assert in_place.kind == "in_place"
    forced = scd2.diff(spec, current, {**current, "sources": ["fdic"]}, forced_reason="split")
    assert (forced.kind, forced.reason) == ("version", "split")
    moved = scd2.diff(spec, current, {**current, "city": "CHARLOTTE", "entity_status": "inactive"})
    assert (moved.kind, moved.reason) == ("version", "status_change")  # reason order
    merged = scd2.diff(spec, current, {**current, "successor_counterparty_id": "CP00000009"})
    assert merged.reason == "merged_into"
    dev = scd2.diff(DEVELOPER, {"name_en": "A", "phone": None}, {"name_en": "A", "phone": "1"})
    assert dev.kind == "in_place"
    assert dt.date(9999, 12, 31) == scd2.OPEN_END


def test_successors_prefer_fdic_and_never_self() -> None:
    s = std()
    absorbed = survive(
        "CP00000002",
        [SourceRecord("gleif", "L2", name="Old Bank", successor_lei="L3", lei="L2")],
        s,
    )
    selfish = survive(
        "CP00000004",
        [SourceRecord("gleif", "L4", name="Self Bank", successor_lei="L4", lei="L4")],
        s,
    )
    golden = {"CP00000002": absorbed, "CP00000004": selfish}
    gleif_xref = {"L2": "CP00000002", "L3": "CP00000003", "L4": "CP00000004"}
    found = resolve_successors(golden, gleif_xref, {})
    assert {k: (v.successor_id, v.cause) for k, v in found.items()} == {
        "CP00000002": ("CP00000003", "gleif_successor")
    }
    fdic = {"CP00000002": Successor("CP00000002", "CP00000001", "fdic_merger")}
    assert resolve_successors(golden, gleif_xref, fdic)["CP00000002"].cause == "fdic_merger"
