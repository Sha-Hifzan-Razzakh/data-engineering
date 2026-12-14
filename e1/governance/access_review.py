"""Quarterly access review and PII-read audit (P6 production features).

Builds the queries over Unity Catalog privilege views and ``system.access.audit``, turns
grant rows into review rows and writes the CSV the reviewer fills in. Decisions go back into
gov.access_review; a separate revoke job acts on ``revoke``.
"""

from __future__ import annotations

import csv
import re
from collections.abc import Iterable, Mapping
from dataclasses import asdict, dataclass, fields
from datetime import date
from pathlib import Path

from e1.catalog.columns import TABLES
from e1.catalog.model import Table

_IDENT = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def _check(catalog: str) -> str:
    if not _IDENT.fullmatch(catalog):
        raise ValueError(f"invalid catalog name {catalog!r}")
    return catalog


def quarter_label(d: date) -> str:
    """2027-02-14 -> '2027-Q1'."""
    return f"{d.year}-Q{(d.month - 1) // 3 + 1}"


def grants_query(catalog: str) -> str:
    """Every table and schema privilege in the catalog, one row per grantee and securable."""
    c = _check(catalog)
    return (
        "SELECT grantee AS principal, "
        "concat_ws('.', table_catalog, table_schema, table_name) AS securable, "
        "privilege_type AS privilege\n"
        f"FROM {c}.information_schema.table_privileges\n"
        "UNION ALL\n"
        "SELECT grantee, concat_ws('.', catalog_name, schema_name), privilege_type\n"
        f"FROM {c}.information_schema.schema_privileges\n"
        "ORDER BY principal, securable, privilege"
    )


def pii_tables(catalog: str, tables: Iterable[Table] = TABLES) -> list[str]:
    """Fully qualified names of tables holding at least one pii column."""
    c = _check(catalog)
    return [f"{c}.{t.fqn}" for t in tables if any(col.classification == "pii" for col in t.columns)]


def pii_reads_query(catalog: str, days: int = 7, tables: Iterable[Table] = TABLES) -> str:
    """Who read a table with a pii column in the last `days` days (system.access.audit)."""
    if days < 1:
        raise ValueError("days must be positive")
    names = ", ".join(f"'{n}'" for n in pii_tables(catalog, tables))
    return (
        "SELECT event_time, user_identity.email AS user_email, action_name, "
        "request_params.full_name_arg AS table_full_name, response.status_code, "
        "source_ip_address\n"
        "FROM system.access.audit\n"
        "WHERE service_name = 'unityCatalog'\n"
        f"  AND event_date >= current_date() - INTERVAL {days} DAYS\n"
        f"  AND request_params.full_name_arg IN ({names})\n"
        "ORDER BY event_time DESC"
    )


@dataclass(frozen=True)
class ReviewRow:
    """One row of gov.access_review, as exported for the reviewer."""

    review_id: int
    review_quarter: str
    principal: str
    principal_type: str
    securable: str
    privilege: str
    decision: str = ""
    reviewed_by: str = ""
    reviewed_at: str = ""


def principal_type(principal: str) -> str:
    """Users are emails, service principals are application ids, the rest are groups."""
    if "@" in principal:
        return "user"
    if re.fullmatch(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", principal):
        return "service_principal"
    return "group"


def review_rows(
    grants: Iterable[Mapping[str, str]], review_date: date, start_id: int = 1
) -> list[ReviewRow]:
    """Turn grant query rows into review rows, deduplicated and sorted."""
    quarter = quarter_label(review_date)
    unique = sorted({(g["principal"], g["securable"], g["privilege"]) for g in grants})
    return [
        ReviewRow(start_id + i, quarter, p, principal_type(p), s, priv)
        for i, (p, s, priv) in enumerate(unique)
    ]


def write_csv(rows: Iterable[ReviewRow], path: Path) -> int:
    """Write the reviewer CSV; returns the number of rows written."""
    path.parent.mkdir(parents=True, exist_ok=True)
    names = [f.name for f in fields(ReviewRow)]
    count = 0
    with path.open("w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=names)
        writer.writeheader()
        for row in rows:
            writer.writerow(asdict(row))
            count += 1
    return count
