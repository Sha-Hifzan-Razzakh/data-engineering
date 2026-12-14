"""Python mirror of the Unity Catalog masks in e1.governance.policy.

The API serves gold from Postgres, where Unity Catalog masks don't exist, so the same
rules are applied here, driven by the same catalog. Results match the SQL functions:
``mask_id_bigint`` is the first 15 hex digits of SHA-256(salt || id) as an integer, so a
masked id is still joinable across tables.
"""

from __future__ import annotations

import datetime as dt
import hashlib
from collections.abc import Callable, Mapping
from enum import StrEnum
from typing import Any

from e1.catalog.columns import table as catalog_table


class Role(StrEnum):
    """Roles the API knows; mirror the Unity Catalog groups."""

    DATA_ENGINEER = "data_engineer"
    ANALYST = "analyst"
    AUDITOR = "auditor"

    @property
    def sees_raw(self) -> bool:
        """Only data engineers see unmasked values (same rule as the UC masks)."""
        return self is Role.DATA_ENGINEER


def mask_id_bigint(value: int | None, salt: str) -> int | None:
    if value is None:
        return None
    digest = hashlib.sha256(f"{salt}{value}".encode()).hexdigest()
    return int(digest[:15], 16)


def mask_id_string(value: str | None, salt: str) -> str | None:
    if value is None:
        return None
    return hashlib.sha256(f"{salt}{value}".encode()).hexdigest()


def mask_birth_date(value: dt.date | None, _salt: str) -> dt.date | None:
    return None if value is None else dt.date(value.year, 1, 1)


def mask_string_null(_value: Any, _salt: str) -> None:
    return None


def mask_contact(value: str | None, _salt: str) -> str | None:
    if value is None:
        return None
    return "*" * max(len(value) - 2, 0) + value[-2:]


def mask_name_initials(value: str | None, _salt: str) -> str | None:
    if value is None:
        return None
    return " ".join(f"{part[0].upper()}." for part in value.split() if part)


MASKS: Mapping[str, Callable[[Any, str], Any]] = {
    "mask_id_bigint": mask_id_bigint,
    "mask_id_string": mask_id_string,
    "mask_birth_date": mask_birth_date,
    "mask_string_null": mask_string_null,
    "mask_contact": mask_contact,
    "mask_name_initials": mask_name_initials,
}


def mask_value(fqn: str, column: str, value: Any, role: Role, salt: str) -> Any:
    """Apply the catalog's mask for ``fqn.column`` unless ``role`` sees raw values."""
    if role.sees_raw:
        return value
    mask = catalog_table(fqn).column(column).mask
    if mask is None:
        return value
    return MASKS[mask](value, salt)


def mask_row(
    row: Mapping[str, Any], sources: Mapping[str, tuple[str, str]], role: Role, salt: str
) -> dict[str, Any]:
    """Mask a result row. ``sources`` maps output keys to their (table fqn, column)."""
    out = dict(row)
    for key, (fqn, column) in sources.items():
        if key in out:
            out[key] = mask_value(fqn, column, out[key], role, salt)
    return out
