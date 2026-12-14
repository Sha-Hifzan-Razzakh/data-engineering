"""Step 7 of counterparty matching: golden records as SCD Type 2 dimensions.

- ``gold.dim_counterparty``: one version per change of a tracked attribute (legal name,
  address, status, parent, successor); descriptive fields (aliases, sources, record count,
  name_std) are updated in place. Values come from survivorship (``e1/p5/survivorship.py``).
- ``gold.dim_developer`` and ``gold.dim_broker`` from the P5 DLD views, linked to their
  counterparty through ``silver.counterparty_xref``.

Mergers and successors (``successor_counterparty_id``):

1. a counterparty retired by matching (``merged`` event this run) gets a closing
   ``merged_into`` version pointing at the survivor;
2. an FDIC merger in ``silver.bank_history`` (absorbed cert -> surviving cert, latest
   effective date wins) points the absorbed bank at the survivor (cause ``fdic_merger``);
3. otherwise a GLEIF ``successor_lei`` does (cause ``gleif_successor``).

A new or changed successor from 2 or 3 is logged as a ``successor_set`` event. Complaints
keep pointing at the absorbed bank's own versions; ``gold.v_complaint_counterparty`` rolls
them up along the successor chain. ``gold.fact_complaint.counterparty_sk`` is refreshed when
that table exists (P2 owns the table; P5 owns the column).
"""

from __future__ import annotations

import datetime as dt
import json
import logging
from collections import defaultdict
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

import psycopg
from psycopg.rows import dict_row

from de_core.pipeline.sqlfiles import run_sql_file
from e1.p5 import scd2
from e1.p5.common import sql_path
from e1.p5.standardise import Standardiser, website_domain
from e1.p5.survivorship import (
    GoldenRecord,
    audit_rows,
    build_golden,
    load_clusters,
    load_last_audit,
    load_source_records,
    write_audit,
)

log = logging.getLogger(__name__)


def counterparty_spec(std: Standardiser) -> scd2.DimSpec:
    def same_name(a: Any, b: Any) -> bool:
        if a is None or b is None:
            return a is b
        return std.name_std(str(a)) == std.name_std(str(b))

    def same_place(a: Any, b: Any) -> bool:
        na = " ".join(str(a).upper().split()) if a is not None else None
        nb = " ".join(str(b).upper().split()) if b is not None else None
        return na == nb

    return scd2.DimSpec(
        table="gold.dim_counterparty",
        key="counterparty_id",
        sk="counterparty_sk",
        tracked={
            "legal_name": "name_change",
            "country": "address_change",
            "region": "address_change",
            "city": "address_change",
            "entity_status": "status_change",
            "parent_counterparty_id": "parent_change",
            "ultimate_parent_counterparty_id": "parent_change",
            "successor_counterparty_id": "merged_into",
        },
        in_place=(
            "name_std",
            "aliases",
            "lei",
            "fdic_cert",
            "is_bank",
            "sources",
            "source_record_count",
        ),
        reason_order=(
            "merged_into",
            "name_change",
            "status_change",
            "address_change",
            "parent_change",
        ),
        equal={
            "legal_name": same_name,
            "country": same_place,
            "region": same_place,
            "city": same_place,
            "aliases": lambda a, b: sorted(a or []) == sorted(b or []),
            "sources": lambda a, b: sorted(a or []) == sorted(b or []),
        },
    )


DEVELOPER = scd2.DimSpec(
    table="gold.dim_developer",
    key="developer_id",
    sk="developer_sk",
    tracked={
        "name_en": "name_change",
        "license_number": "licence_change",
        "licence_status": "status_change",
        "counterparty_id": "link_change",
    },
    in_place=("name_ar", "license_type", "license_expiry_date", "website_domain", "phone"),
    reason_order=("name_change", "licence_change", "status_change", "link_change"),
)

BROKER = scd2.DimSpec(
    table="gold.dim_broker",
    key="broker_key",
    sk="broker_sk",
    tracked={
        "name_en": "name_change",
        "office_id": "office_change",
        "office_name": "office_change",
        "office_counterparty_id": "office_change",
        "licence_status": "status_change",
    },
    in_place=(
        "broker_id",
        "name_ar",
        "gender",
        "license_start_date",
        "license_end_date",
        "phone",
        "website",
    ),
    reason_order=("name_change", "office_change", "status_change"),
)


@dataclass(frozen=True)
class Successor:
    counterparty_id: str
    successor_id: str
    cause: str  # match_merge | fdic_merger | gleif_successor
    detail: dict[str, Any] = field(default_factory=dict)


class GoldenRuleError(Exception):
    """Rule M02 or M03 failed; the step's writes are rolled back."""

    def __init__(self, summary: GoldenSummary) -> None:
        bad = {
            k: v
            for k, v in {**summary.m02, **{f"{k}:m03": v for k, v in summary.m03.items()}}.items()
            if v
        }
        super().__init__(f"golden record rules failed: {bad}")
        self.summary = summary


@dataclass
class GoldenSummary:
    golden: int = 0
    audited: int = 0
    successors: dict[str, int] = field(default_factory=dict)
    successor_events: int = 0
    dims: dict[str, dict[str, Any]] = field(default_factory=dict)
    complaints_linked: int | None = None
    m02: dict[str, list[Any]] = field(default_factory=dict)
    m03: dict[str, list[Any]] = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        return not any(self.m02.values()) and not any(self.m03.values())

    def as_dict(self) -> dict[str, Any]:
        return {
            "golden": self.golden,
            "audited": self.audited,
            "successors": self.successors,
            "successor_events": self.successor_events,
            "dims": self.dims,
            "complaints_linked": self.complaints_linked,
            "m02_violations": {k: len(v) for k, v in self.m02.items()},
            "m03_violations": {k: len(v) for k, v in self.m03.items()},
        }


# --------------------------------------------------------------------------- lookups


def _exists(conn: psycopg.Connection, qualified: str) -> bool:
    row = conn.execute("SELECT to_regclass(%s) IS NOT NULL", (qualified,)).fetchone()
    return bool(row and row[0])


def xref_map(conn: psycopg.Connection, source: str) -> dict[str, str]:
    return {
        k: cp
        for k, cp in conn.execute(
            "SELECT source_key, counterparty_id FROM silver.counterparty_xref WHERE source = %s",
            (source,),
        ).fetchall()
    }


def fdic_mergers(conn: psycopg.Connection, fdic_xref: Mapping[str, str]) -> dict[str, Successor]:
    """Absorbed counterparty -> surviving counterparty from ``silver.bank_history``.

    absorbed cert = ``outgoing_cert`` (else ``cert``), survivor = ``surviving_cert``; the
    latest effective date wins when a bank was absorbed more than once.
    """
    if not _exists(conn, "silver.bank_history"):
        return {}
    deleted = ""
    if conn.execute(
        "SELECT 1 FROM information_schema.columns WHERE table_schema = 'silver' "
        "AND table_name = 'bank_history' AND column_name = 'is_deleted'"
    ).fetchone():
        deleted = "AND NOT is_deleted"
    rows = conn.execute(
        "SELECT coalesce(outgoing_cert, cert) AS absorbed, surviving_cert, effective_date, "
        "event_id::text FROM silver.bank_history WHERE is_merger AND surviving_cert IS NOT NULL "
        f"{deleted} ORDER BY effective_date NULLS FIRST, event_id"
    ).fetchall()
    out: dict[str, Successor] = {}
    for absorbed, survivor, effective, event_id in rows:
        if absorbed is None or absorbed == survivor:
            continue
        a = fdic_xref.get(str(absorbed))
        s = fdic_xref.get(str(survivor))
        if a is None or s is None or a == s:
            continue
        out[a] = Successor(
            a,
            s,
            "fdic_merger",
            {
                "absorbed_cert": absorbed,
                "surviving_cert": survivor,
                "effective_date": str(effective) if effective else None,
                "event_id": event_id,
            },
        )
    return out


def match_merges(conn: psycopg.Connection, run_id: int) -> dict[str, str]:
    """Counterparty ids retired into a survivor by this run's clustering."""
    return {
        retired: survivor
        for survivor, retired in conn.execute(
            "SELECT counterparty_id, related_counterparty_id FROM ctl.counterparty_event "
            "WHERE run_id = %s AND event_type = 'merged'",
            (run_id,),
        ).fetchall()
    }


def forced_reasons(conn: psycopg.Connection, run_id: int) -> dict[str, str]:
    """split / unmerged for both ids of this run's split and unmerged events."""
    out: dict[str, str] = {}
    for etype, cp, related in conn.execute(
        "SELECT event_type, counterparty_id, related_counterparty_id FROM ctl.counterparty_event "
        "WHERE run_id = %s AND event_type IN ('split', 'unmerged') ORDER BY event_id",
        (run_id,),
    ).fetchall():
        for x in (cp, related):
            if x:
                out.setdefault(x, etype)
    return out


# --------------------------------------------------------------------------- counterparty


def resolve_successors(
    golden: Mapping[str, GoldenRecord],
    gleif_xref: Mapping[str, str],
    fdic: Mapping[str, Successor],
) -> dict[str, Successor]:
    """FDIC mergers first, then GLEIF successor LEIs; never a counterparty to itself."""
    out = dict(fdic)
    for cp, g in golden.items():
        if cp in out or not g.successor_lei:
            continue
        s = gleif_xref.get(g.successor_lei)
        if s and s != cp:
            out[cp] = Successor(cp, s, "gleif_successor", {"successor_lei": g.successor_lei})
    return {k: v for k, v in out.items() if k in golden}


def counterparty_rows(
    golden: Mapping[str, GoldenRecord],
    gleif_xref: Mapping[str, str],
    successors: Mapping[str, Successor],
) -> dict[str, dict[str, Any]]:
    rows: dict[str, dict[str, Any]] = {}
    for cp, g in golden.items():
        parent = gleif_xref.get(g.parent_lei) if g.parent_lei else None
        ultimate = gleif_xref.get(g.ultimate_parent_lei) if g.ultimate_parent_lei else None
        succ = successors.get(cp)
        rows[cp] = {
            "legal_name": g.legal_name,
            "name_std": g.name_std,
            "aliases": list(g.aliases),
            "country": (g.country or "")[:2] or None,
            "region": g.region,
            "city": g.city,
            "lei": g.lei,
            "fdic_cert": g.fdic_cert,
            "is_bank": g.is_bank,
            "entity_status": g.entity_status,
            "parent_counterparty_id": parent if parent != cp else None,
            "ultimate_parent_counterparty_id": ultimate if ultimate != cp else None,
            "successor_counterparty_id": succ.successor_id if succ else None,
            "sources": list(g.sources),
            "source_record_count": g.source_record_count,
        }
    return rows


def retired_rows(
    current: Mapping[str, Mapping[str, Any]],
    merged: Mapping[str, str],
    desired: Mapping[str, Any],
) -> dict[str, dict[str, Any]]:
    """Rows for ids that matching retired into a survivor.

    This run's ``merged`` events get a ``merged_into`` version pointing at the survivor,
    with no sources. Ids retired by earlier runs keep that version as it is, so they stay
    resolvable instead of being closed as removed.
    """
    out: dict[str, dict[str, Any]] = {}
    skip = {"counterparty_sk", "version", "valid_from"}
    for cp, cur in current.items():
        if cp in desired:
            continue
        if cp in merged:
            row = {k: v for k, v in cur.items() if k not in skip}
            row.update(successor_counterparty_id=merged[cp], sources=[], source_record_count=0)
            out[cp] = row
        elif cur.get("successor_counterparty_id") and not cur.get("source_record_count"):
            out[cp] = {k: v for k, v in cur.items() if k not in skip}
    return out


def _successor_events(
    conn: psycopg.Connection,
    run_id: int,
    successors: Mapping[str, Successor],
    before: Mapping[str, Mapping[str, Any]],
) -> int:
    rows = []
    for cp, s in sorted(successors.items()):
        prev = before.get(cp, {}).get("successor_counterparty_id")
        if prev == s.successor_id:
            continue
        rows.append((run_id, cp, s.successor_id, json.dumps(s.detail), s.cause))
    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO ctl.counterparty_event (run_id, event_type, counterparty_id, "
            "related_counterparty_id, source_keys_moved, cause) "
            "VALUES (%s, 'successor_set', %s, %s, %s, %s)",
            rows,
        )
    return len(rows)


# --------------------------------------------------------------------------- DLD


def developer_rows(conn: psycopg.Connection) -> dict[int, dict[str, Any]]:
    if not _exists(conn, "silver.v_p5_dld_developer"):
        return {}
    xref = xref_map(conn, "dld_developer")
    domains: dict[str, str] = {}
    if _exists(conn, "silver.match_name"):
        domains = {
            k: d
            for k, d in conn.execute(
                "SELECT DISTINCT ON (source_key) source_key, website_domain "
                "FROM silver.match_name WHERE source = 'dld_developer' "
                "AND website_domain IS NOT NULL ORDER BY source_key, variant_no"
            ).fetchall()
        }
    out: dict[int, dict[str, Any]] = {}
    with conn.cursor(row_factory=dict_row) as cur:
        for r in cur.execute(
            "SELECT developer_id, name_en, name_ar, licence_status FROM silver.v_p5_dld_developer "
            "WHERE developer_id IS NOT NULL AND name_en IS NOT NULL"
        ).fetchall():
            key = str(r["developer_id"])
            out[int(r["developer_id"])] = {
                "name_en": r["name_en"].strip(),
                "name_ar": r["name_ar"],
                "license_number": None,  # no developer licence feed yet
                "license_type": None,
                "license_expiry_date": None,
                "licence_status": r["licence_status"] or "unknown",
                "counterparty_id": xref.get(key),
                "website_domain": website_domain(domains.get(key)),
                "phone": None,
            }
    return out


def broker_rows(conn: psycopg.Connection) -> dict[str, dict[str, Any]]:
    if not _exists(conn, "silver.v_p5_dld_broker"):
        return {}
    offices = xref_map(conn, "dld_office")
    out: dict[str, dict[str, Any]] = {}
    with conn.cursor(row_factory=dict_row) as cur:
        for r in cur.execute(
            "SELECT broker_key, broker_id, name_en, name_ar, office_name, office_name_upper, "
            "licence_start, licence_end, licence_status FROM silver.v_p5_dld_broker "
            "WHERE broker_key IS NOT NULL AND name_en IS NOT NULL"
        ).fetchall():
            out[str(r["broker_key"])] = {
                "broker_id": r["broker_id"],
                "name_en": r["name_en"].strip(),
                "name_ar": r["name_ar"],
                "gender": None,  # not in the P2 broker feed
                "office_id": None,  # DLD has no office id in P2 yet
                "office_name": r["office_name"],
                "office_counterparty_id": offices.get(r["office_name_upper"] or ""),
                "license_start_date": r["licence_start"],
                "license_end_date": r["licence_end"],
                "licence_status": r["licence_status"] or "unknown",
                "phone": None,
                "website": None,
            }
    return out


# --------------------------------------------------------------------------- run


def link_complaints(conn: psycopg.Connection) -> int | None:
    """Point ``gold.fact_complaint.counterparty_sk`` at golden versions; None if no table."""
    if not _exists(conn, "gold.fact_complaint"):
        log.info("gold.fact_complaint not built yet; complaint linkage skipped")
        return None
    return run_sql_file(conn, sql_path("refresh/fact_complaint_counterparty.sql"))


def run_golden(
    conn: psycopg.Connection, run_id: int, run_date: dt.date, std: Standardiser
) -> GoldenSummary:
    """Survivorship, audit and the three SCD2 dimensions in one transaction.

    Raises :class:`GoldenRuleError` (nothing written) when rule M02 or M03 fails.
    """
    summary = GoldenSummary()
    cp_spec = counterparty_spec(std)
    with conn.transaction():
        records = load_source_records(conn)
        golden = build_golden(load_clusters(conn), records, std)
        summary.golden = len(golden)
        summary.audited = write_audit(conn, run_id, audit_rows(golden, load_last_audit(conn), std))

        gleif_xref = xref_map(conn, "gleif")
        successors = resolve_successors(
            golden, gleif_xref, fdic_mergers(conn, xref_map(conn, "fdic"))
        )
        counts: dict[str, int] = defaultdict(int)
        for s in successors.values():
            counts[s.cause] += 1

        current = {k: dict(v) for k, v in scd2.load_current(conn, cp_spec).items()}
        desired = counterparty_rows(golden, gleif_xref, successors)
        merged = match_merges(conn, run_id)
        retired = retired_rows(current, merged, desired)
        counts["match_merge"] = sum(1 for cp in retired if cp in merged)
        summary.successors = dict(sorted(counts.items()))
        summary.successor_events = _successor_events(conn, run_id, successors, current)

        result = scd2.apply(
            conn,
            cp_spec,
            {**desired, **retired},
            run_id,
            run_date,
            forced=forced_reasons(conn, run_id),
        )
        summary.dims["dim_counterparty"] = result.as_dict()
        summary.dims["dim_developer"] = scd2.apply(
            conn, DEVELOPER, developer_rows(conn), run_id, run_date
        ).as_dict()
        summary.dims["dim_broker"] = scd2.apply(
            conn, BROKER, broker_rows(conn), run_id, run_date
        ).as_dict()

        summary.complaints_linked = link_complaints(conn)
        for name, spec in (
            ("dim_counterparty", cp_spec),
            ("dim_developer", DEVELOPER),
            ("dim_broker", BROKER),
        ):
            summary.m02[name] = scd2.check_m02(conn, spec)
            summary.m03[name] = scd2.check_m03(conn, spec)
        if not summary.ok:
            raise GoldenRuleError(summary)  # rolls the transaction back
    return summary
