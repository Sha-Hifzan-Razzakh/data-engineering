"""PII masking from ``ctl.column_map``.

A column is PII when a ``column_map`` row with ``is_pii`` names it: as ``target_column`` for
silver, as any of ``source_columns`` for bronze and quarantine (quarantine tables of target
rules carry target names, so they are matched too). Masked values are ``"•••"``; ``null``
stays ``null``. JSON payload columns (API bronze) have their PII keys masked inside.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any, Literal

import psycopg

from de_core.inspect.db import Row

MASK = "•••"

Layer = Literal["bronze", "silver", "quarantine"]


def pii_columns(
    conn: psycopg.Connection[Any], pipeline_id: str, entity: str, layer: Layer
) -> set[str]:
    rows = conn.execute(
        "SELECT source_columns, target_column FROM ctl.column_map"
        " WHERE pipeline_id = %s AND entity = %s AND is_pii",
        (pipeline_id, entity),
    ).fetchall()
    out: set[str] = set()
    for sources, target in rows:
        if layer == "silver":
            out.add(target)
        else:
            out.update(sources or [])
            if layer == "quarantine":
                out.add(target)
    return out


def _mask_value(value: Any) -> Any:
    return None if value is None else MASK


def _mask_payload(value: Any, pii: set[str]) -> Any:
    if isinstance(value, dict):
        return {
            k: (_mask_value(v) if k in pii else _mask_payload(v, pii)) for k, v in value.items()
        }
    if isinstance(value, list):
        return [_mask_payload(v, pii) for v in value]
    return value


def mask_rows(rows: Iterable[Row], pii: set[str], *, show_pii: bool) -> list[Row]:
    """Rows with every PII column (and PII key inside JSON values) replaced by ``"•••"``."""
    if show_pii or not pii:
        return list(rows)
    return [
        {k: (_mask_value(v) if k in pii else _mask_payload(v, pii)) for k, v in row.items()}
        for row in rows
    ]
