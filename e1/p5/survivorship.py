"""Step 7 of counterparty matching: survivorship, one golden record per counterparty.

Every source record in ``silver.counterparty_xref`` contributes its attribute values; for each
attribute the first source in a priority list that has a value wins (ADR-035):

- legal name and address (country, region, city): GLEIF, then FDIC, then DLD, then CFPB;
- entity status: FDIC's active flag, then GLEIF's entity status;
- parent: GLEIF's direct and ultimate parent (``silver.lei_hierarchy``).

Inside one source the record with the lowest ``source_key`` wins, so the choice is
deterministic. A cosmetic difference is not a change: two legal names with the same
standardised form are the same value (``same_value``), so a source that only re-cases or
re-punctuates a name never creates a new SCD version or audit row.

``ctl.survivorship_audit`` gets one row per attribute the first time a counterparty is
seen, then only for attributes whose chosen value changed since the last audited value.
"""

from __future__ import annotations

import json
import logging
from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

import psycopg
from psycopg.rows import dict_row

from e1.p5.standardise import Standardiser, normalise_city, normalise_region

log = logging.getLogger(__name__)

ATTRIBUTES = ("legal_name", "country", "region", "city", "entity_status", "parent_lei")

#: Source priority per attribute (ADR-035). Sources not listed never supply that attribute.
PRIORITY: Mapping[str, tuple[str, ...]] = {
    "legal_name": ("gleif", "fdic", "dld_developer", "dld_office", "cfpb"),
    "country": ("gleif", "fdic", "dld_developer", "dld_office", "cfpb"),
    "region": ("gleif", "fdic", "dld_developer", "dld_office"),
    "city": ("gleif", "fdic", "dld_developer", "dld_office"),
    "entity_status": ("fdic", "gleif"),
    "parent_lei": ("gleif",),
}


def rule_text(attribute: str) -> str:
    """``priority:gleif>fdic>dld_developer>dld_office>cfpb``."""
    return "priority:" + ">".join(PRIORITY[attribute])


@dataclass(frozen=True, order=True)
class SourceRecord:
    """The survivorship inputs of one source record, already normalised."""

    source: str
    source_key: str
    name: str | None = None
    other_names: tuple[str, ...] = ()
    country: str | None = None
    region: str | None = None
    city: str | None = None
    entity_status: str | None = None  # active | inactive | None
    lei: str | None = None
    fdic_cert: int | None = None
    parent_lei: str | None = None
    ultimate_parent_lei: str | None = None
    successor_lei: str | None = None

    @property
    def entity(self) -> str:
        return f"{self.source}:{self.source_key}"

    def value(self, attribute: str) -> str | None:
        v = getattr(self, "name" if attribute == "legal_name" else attribute)
        return v if v not in (None, "") else None


@dataclass(frozen=True)
class Decision:
    """The survivorship result for one attribute of one counterparty."""

    attribute: str
    value: str | None
    source: str | None
    source_key: str | None
    rule: str
    candidates: tuple[dict[str, Any], ...]


@dataclass(frozen=True)
class GoldenRecord:
    counterparty_id: str
    legal_name: str
    name_std: str
    aliases: tuple[str, ...]
    country: str | None
    region: str | None
    city: str | None
    entity_status: str
    lei: str | None
    fdic_cert: int | None
    parent_lei: str | None
    ultimate_parent_lei: str | None
    successor_lei: str | None
    sources: tuple[str, ...]
    source_record_count: int
    members: tuple[str, ...]
    decisions: tuple[Decision, ...] = field(default=())

    @property
    def is_bank(self) -> bool:
        return self.fdic_cert is not None

    def decision(self, attribute: str) -> Decision:
        return next(d for d in self.decisions if d.attribute == attribute)


def normalise_status(value: Any) -> str | None:
    """FDIC ``is_active`` (bool) or GLEIF ``entity_status`` text -> active | inactive | None."""
    if value is None:
        return None
    if isinstance(value, bool):
        return "active" if value else "inactive"
    text = str(value).strip().upper()
    if text in {"ACTIVE", "TRUE", "1"}:
        return "active"
    if text in {"INACTIVE", "FALSE", "0"}:
        return "inactive"
    return None  # GLEIF "NULL" and anything unknown carry no evidence


def same_value(attribute: str, a: str | None, b: str | None, std: Standardiser) -> bool:
    """Tolerance: names compare by standardised form, places case- and space-insensitively."""
    if a is None or b is None:
        return a is b
    if attribute == "legal_name":
        return std.name_std(a) == std.name_std(b)
    if attribute in {"region", "city", "country"}:
        return " ".join(a.upper().split()) == " ".join(b.upper().split())
    return a == b


def choose(attribute: str, members: Sequence[SourceRecord]) -> Decision:
    """First source in the attribute's priority list with a value; lowest key inside a source."""
    order = {s: i for i, s in enumerate(PRIORITY[attribute])}
    ranked = sorted(
        (m for m in members if m.source in order),
        key=lambda m: (order[m.source], m.source_key),
    )
    candidates = tuple(
        {"source": m.source, "source_key": m.source_key, "value": m.value(attribute)}
        for m in ranked
    )
    for m in ranked:
        v = m.value(attribute)
        if v is not None:
            return Decision(attribute, v, m.source, m.source_key, rule_text(attribute), candidates)
    return Decision(attribute, None, None, None, rule_text(attribute), candidates)


def _first(values: Iterable[Any]) -> Any:
    return next((v for v in values if v is not None), None)


def survive(
    counterparty_id: str, members: Sequence[SourceRecord], std: Standardiser
) -> GoldenRecord:
    """One golden record from the cluster's source records."""
    if not members:
        raise ValueError(f"{counterparty_id} has no source records")
    members = sorted(members)
    decisions = tuple(choose(a, members) for a in ATTRIBUTES)
    by_attr = {d.attribute: d for d in decisions}
    legal_name = by_attr["legal_name"].value or members[0].source_key
    gleif = [m for m in members if m.source == "gleif"]
    fdic = [m for m in members if m.source == "fdic"]
    names: dict[str, str] = {}
    for m in members:
        for n in (m.name, *m.other_names):
            if n and n.strip() and n.strip().upper() != legal_name.strip().upper():
                names.setdefault(n.strip().upper(), n.strip())
    status = by_attr["entity_status"].value or "unknown"
    return GoldenRecord(
        counterparty_id=counterparty_id,
        legal_name=legal_name,
        name_std=std.name_std(legal_name),
        aliases=tuple(sorted(names.values(), key=str.upper)),
        country=by_attr["country"].value,
        region=by_attr["region"].value,
        city=by_attr["city"].value,
        entity_status=status,
        lei=_first(m.lei for m in gleif),
        fdic_cert=_first(m.fdic_cert for m in fdic),
        parent_lei=by_attr["parent_lei"].value,
        ultimate_parent_lei=_first(m.ultimate_parent_lei for m in gleif),
        successor_lei=_first(m.successor_lei for m in gleif),
        sources=tuple(sorted({m.source for m in members})),
        source_record_count=len(members),
        members=tuple(m.entity for m in members),
        decisions=decisions,
    )


# --------------------------------------------------------------------------- database


def _relation(conn: psycopg.Connection, qualified: str) -> bool:
    row = conn.execute("SELECT to_regclass(%s) IS NOT NULL", (qualified,)).fetchone()
    return bool(row and row[0])


def _has_column(conn: psycopg.Connection, qualified: str, column: str) -> bool:
    schema, _, table = qualified.partition(".")
    row = conn.execute(
        "SELECT 1 FROM information_schema.columns "
        "WHERE table_schema = %s AND table_name = %s AND column_name = %s",
        (schema, table, column),
    ).fetchone()
    return row is not None


def _not_deleted(conn: psycopg.Connection, table: str) -> str:
    return "AND NOT is_deleted" if _has_column(conn, table, "is_deleted") else ""


def _gleif_query(conn: psycopg.Connection) -> str:
    parent = ""
    join = ""
    if _relation(conn, "silver.lei_hierarchy"):
        parent = ", h.direct_parent_lei::text AS parent_lei, h.ultimate_parent_lei::text AS up"
        join = " LEFT JOIN silver.lei_hierarchy h ON h.lei = e.lei"
    else:
        parent = ", NULL::text AS parent_lei, NULL::text AS up"
    status = (
        "e.entity_status" if _has_column(conn, "silver.lei_entity", "entity_status") else "NULL"
    )
    successor = (
        "e.successor_lei::text"
        if _has_column(conn, "silver.lei_entity", "successor_lei")
        else "NULL"
    )
    other = "e.other_names" if _has_column(conn, "silver.lei_entity", "other_names") else "NULL"
    region = "e.legal_region" if _has_column(conn, "silver.lei_entity", "legal_region") else "NULL"
    return (
        "SELECT e.lei::text AS source_key, e.legal_name AS name, "
        f"{other}::text[] AS other_names, e.legal_country::text AS country, "
        f"{region}::text AS region, e.legal_city::text AS city, {status}::text AS status, "
        f"e.lei::text AS lei, NULL::integer AS fdic_cert, {successor} AS successor_lei"
        f"{parent} FROM silver.lei_entity e{join} WHERE TRUE "
        + _not_deleted(conn, "silver.lei_entity").replace("is_deleted", "e.is_deleted")
    )


def _queries(conn: psycopg.Connection) -> dict[str, str]:
    """One SELECT per source table that exists; same column list for each."""
    cols = (
        "{key} AS source_key, {name} AS name, NULL::text[] AS other_names, {country} AS country, "
        "{region} AS region, {city} AS city, {status} AS status, NULL::text AS lei, "
        "{cert} AS fdic_cert, NULL::text AS successor_lei, NULL::text AS parent_lei, "
        "NULL::text AS up"
    )
    out: dict[str, str] = {}
    if _relation(conn, "silver.lei_entity"):
        out["gleif"] = _gleif_query(conn)
    if _relation(conn, "silver.bank_institution"):
        status = (
            "is_active" if _has_column(conn, "silver.bank_institution", "is_active") else "NULL"
        )
        out["fdic"] = (
            "SELECT "
            + cols.format(
                key="cert::text",
                name="name",
                country="'US'::text",
                region="state_code::text",
                city="city::text",
                status=f"{status}::text",
                cert="cert",
            )
            + " FROM silver.bank_institution WHERE TRUE "
            + _not_deleted(conn, "silver.bank_institution")
        )
    if _relation(conn, "silver.complaint"):
        out["cfpb"] = (
            "SELECT DISTINCT "
            + cols.format(
                key="company_name",
                name="company_name",
                country="'US'::text",
                region="NULL::text",
                city="NULL::text",
                status="NULL::text",
                cert="NULL::integer",
            )
            + " FROM silver.complaint WHERE company_name IS NOT NULL "
            + _not_deleted(conn, "silver.complaint")
        )
    if _relation(conn, "silver.v_p5_dld_developer"):
        out["dld_developer"] = (
            "SELECT "
            + cols.format(
                key="developer_id::text",
                name="name_en",
                country="'AE'::text",
                region="'DUBAI'::text",
                city="'DUBAI'::text",
                status="NULL::text",
                cert="NULL::integer",
            )
            + " FROM silver.v_p5_dld_developer WHERE name_en IS NOT NULL"
        )
    if _relation(conn, "silver.v_p5_dld_broker"):
        out["dld_office"] = (
            "SELECT DISTINCT "
            + cols.format(
                key="office_name_upper",
                name="office_name",
                country="'AE'::text",
                region="'DUBAI'::text",
                city="'DUBAI'::text",
                status="NULL::text",
                cert="NULL::integer",
            )
            + " FROM silver.v_p5_dld_broker WHERE office_name IS NOT NULL"
        )
    return out


def _record(source: str, row: Mapping[str, Any]) -> SourceRecord:
    cert = row.get("fdic_cert")
    return SourceRecord(
        source=source,
        source_key=str(row["source_key"]).strip(),
        name=(str(row["name"]).strip() or None) if row.get("name") else None,
        other_names=tuple(n for n in (row.get("other_names") or []) if n and str(n).strip()),
        country=(str(row["country"]).strip().upper() or None) if row.get("country") else None,
        region=normalise_region(row.get("region")),
        city=normalise_city(row.get("city")),
        entity_status=normalise_status(row.get("status")),
        lei=(str(row["lei"]).strip().upper() or None) if row.get("lei") else None,
        fdic_cert=int(cert) if cert not in (None, "") else None,
        parent_lei=(str(row["parent_lei"]).strip().upper() or None)
        if row.get("parent_lei")
        else None,
        ultimate_parent_lei=(str(row["up"]).strip().upper() or None) if row.get("up") else None,
        successor_lei=(str(row["successor_lei"]).strip().upper() or None)
        if row.get("successor_lei")
        else None,
    )


def load_source_records(conn: psycopg.Connection) -> dict[str, SourceRecord]:
    """Source records that are in ``silver.counterparty_xref``, keyed ``source:source_key``.

    Only mapped records are read, so a large source (all of GLEIF) costs only its matches.
    """
    out: dict[str, SourceRecord] = {}
    for source, query in _queries(conn).items():
        mapped = (
            f"SELECT q.* FROM ({query}) q WHERE q.source_key IN "
            "(SELECT x.source_key FROM silver.counterparty_xref x WHERE x.source = %s)"
        )
        with conn.cursor(row_factory=dict_row) as cur:
            for row in cur.execute(mapped.encode(), (source,)).fetchall():
                if row.get("source_key") in (None, ""):
                    continue
                rec = _record(source, row)
                out.setdefault(rec.entity, rec)
    return out


def load_clusters(conn: psycopg.Connection) -> dict[str, list[str]]:
    """``counterparty_id -> [source:source_key, ...]`` from ``silver.counterparty_xref``."""
    clusters: dict[str, list[str]] = defaultdict(list)
    for cp, src, key in conn.execute(
        "SELECT counterparty_id, source, source_key FROM silver.counterparty_xref "
        "ORDER BY counterparty_id, source, source_key"
    ).fetchall():
        clusters[cp].append(f"{src}:{key}")
    return dict(clusters)


def build_golden(
    clusters: Mapping[str, Sequence[str]],
    records: Mapping[str, SourceRecord],
    std: Standardiser,
) -> dict[str, GoldenRecord]:
    """One golden record per counterparty whose members are still in the source tables.

    A member missing from the source tables (deleted since matching) is skipped; a cluster
    with no member left gets no golden record.
    """
    out: dict[str, GoldenRecord] = {}
    for cp, members in sorted(clusters.items()):
        present = [records[m] for m in members if m in records]
        missing = [m for m in members if m not in records]
        if missing:
            log.warning("%s: %d xref member(s) not in source tables: %s", cp, len(missing), missing)
        if present:
            out[cp] = survive(cp, present, std)
    return out


def load_last_audit(conn: psycopg.Connection) -> dict[tuple[str, str], str | None]:
    """The latest audited chosen value per (counterparty_id, attribute)."""
    rows = conn.execute(
        "SELECT DISTINCT ON (counterparty_id, attribute) counterparty_id, attribute, chosen_value "
        "FROM ctl.survivorship_audit ORDER BY counterparty_id, attribute, run_id DESC"
    ).fetchall()
    return {(cp, attr): value for cp, attr, value in rows}


def audit_rows(
    golden: Mapping[str, GoldenRecord],
    last: Mapping[tuple[str, str], str | None],
    std: Standardiser,
) -> list[tuple[str, Decision]]:
    """Decisions to audit: all attributes for a new counterparty, else changed ones only."""
    out: list[tuple[str, Decision]] = []
    for cp, g in sorted(golden.items()):
        for d in g.decisions:
            key = (cp, d.attribute)
            if key in last and same_value(d.attribute, last[key], d.value, std):
                continue
            out.append((cp, d))
    return out


def write_audit(conn: psycopg.Connection, run_id: int, rows: Sequence[tuple[str, Decision]]) -> int:
    """Insert audit rows (inside the caller's transaction)."""
    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO ctl.survivorship_audit (run_id, counterparty_id, attribute, "
            "chosen_value, chosen_source, chosen_source_key, rule, candidates) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s) "
            "ON CONFLICT (run_id, counterparty_id, attribute) DO UPDATE SET "
            "chosen_value = EXCLUDED.chosen_value, chosen_source = EXCLUDED.chosen_source, "
            "chosen_source_key = EXCLUDED.chosen_source_key, rule = EXCLUDED.rule, "
            "candidates = EXCLUDED.candidates",
            [
                (
                    run_id,
                    cp,
                    d.attribute,
                    d.value,
                    d.source,
                    d.source_key,
                    d.rule,
                    json.dumps(list(d.candidates)),
                )
                for cp, d in rows
            ],
        )
    return len(rows)
