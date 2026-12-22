"""PII masking of query rows, with the Inspector's rule (``de_core.inspect.pii``).

A column is PII when a ``ctl.column_map`` row with ``is_pii`` names it; quarantine rows are
matched on both source and target names. Masked values are ``"•••"``, ``null`` stays ``null``,
and PII keys inside JSON values (a quarantined row's payload) are masked too. Nothing is
masked when ``INSPECT_SHOW_PII`` is true, the same switch the Inspector honours, so the
assistant never shows more than the Inspector would.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from typing import Any

import psycopg

from de_core.inspect.pii import MASK, Layer, pii_columns
from de_core.inspect.pii import mask_rows as _mask_dict_rows
from de_core.inspect.settings import Settings

__all__ = ["MASK", "collect_pii", "mask_rows", "show_pii_from_env"]


def show_pii_from_env(env: Mapping[str, str] | None = None) -> bool:
    """``INSPECT_SHOW_PII`` (default false), read exactly as the Inspector reads it."""
    return Settings.from_env(env).show_pii


def collect_pii(
    conn: psycopg.Connection[Any],
    pairs: Iterable[tuple[str, str]],
    layer: Layer = "quarantine",
) -> set[str]:
    """PII column names of every ``(pipeline_id, entity)`` pair, for rows of ``layer``."""
    out: set[str] = set()
    for pipeline_id, entity in pairs:
        out |= pii_columns(conn, pipeline_id, entity, layer)
    return out


def mask_rows(
    columns: Sequence[str],
    rows: Iterable[Sequence[Any]],
    pii: set[str],
    *,
    show_pii: bool,
) -> list[tuple[Any, ...]]:
    """Tuple rows with every PII column, and every PII key inside JSON values, masked."""
    if show_pii or not pii:
        return [tuple(r) for r in rows]
    as_dicts = [dict(zip(columns, r, strict=True)) for r in rows]
    return [tuple(d[c] for c in columns) for d in _mask_dict_rows(as_dicts, pii, show_pii=False)]
