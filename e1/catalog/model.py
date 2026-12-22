"""Typed building blocks for the catalog."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Literal

Classification = Literal["public", "internal", "confidential", "pii"]
PiiKind = Literal["direct", "quasi"]
Retention = Literal["R1", "R2", "R3"]
Layer = Literal["silver", "gold"]

RETENTION_RULES: dict[str, str] = {
    "R1": "30 days in Azure; nightly purge of older bronze files, then VACUUM",
    "R2": "3 years from the business date; monthly purge, then VACUUM with 7-day time travel",
    "R3": "Life of the project; no purge",
}

MASK_FUNCTIONS: dict[str, str] = {
    "mask_birth_date": "1 January of the birth year",
    "mask_string_null": "NULL",
    "mask_id_bigint": "Salted SHA-256, first 15 hex digits as BIGINT (still joinable)",
    "mask_id_string": "SHA-256 hex of salt plus value",
    "mask_name_initials": "Initials, for example 'A. K.'",
    "mask_contact": "All but the last 2 characters replaced by '*'",
}

ROW_FILTERS: dict[str, str] = {
    "district_filter": "Rows whose district_sk maps to the user's region group",
    "account_filter": "district_filter applied to the account's district_sk",
    "region_filter": "Rows whose region maps to the user's region group",
}

_DECIMAL = re.compile(r"numeric\((\d+),\s*(\d+)\)")
_CHAR = re.compile(r"char\(\d+\)")


@dataclass(frozen=True)
class Column:
    """One column, described once."""

    name: str
    type: str  # Postgres type as used locally
    nullable: bool
    description: str
    classification: Classification = "internal"
    pii_kind: PiiKind | None = None
    mask: str | None = None

    def uc_type(self) -> str:
        """Spark / Unity Catalog type for this column."""
        return to_uc_type(self.type)


@dataclass(frozen=True)
class Table:
    """One silver or gold table."""

    schema: Layer
    name: str
    grain: str
    owner: str
    description: str
    retention: Retention
    primary_key: tuple[str, ...]
    columns: tuple[Column, ...]
    row_filter: str | None = None
    row_filter_column: str | None = None
    kind: str = field(default="table")

    @property
    def fqn(self) -> str:
        return f"{self.schema}.{self.name}"

    def column(self, name: str) -> Column:
        for col in self.columns:
            if col.name == name:
                return col
        raise KeyError(f"{self.fqn} has no column {name}")


def to_uc_type(pg_type: str) -> str:
    """Map a Postgres type to its Spark SQL type."""
    t = pg_type.strip().lower()
    if m := _DECIMAL.fullmatch(t):
        return f"DECIMAL({m.group(1)},{m.group(2)})"
    if _CHAR.fullmatch(t):
        return "STRING"
    mapping = {
        "bigint": "BIGINT",
        "integer": "INT",
        "smallint": "SMALLINT",
        "text": "STRING",
        "date": "DATE",
        "boolean": "BOOLEAN",
        "timestamptz": "TIMESTAMP",
        "numeric": "DECIMAL(38,18)",
    }
    if t not in mapping:
        raise ValueError(f"no Unity Catalog mapping for type {pg_type!r}")
    return mapping[t]
