"""Field naming shared by every source: snake_case headers and canonical field maps.

A pipeline's columns read *canonical* field names. A bulk CSV and an API can name the same
field differently ("Timely response?" in the CSV, ``timely`` in the API), so each read path
carries a ``field_map`` of ``canonical: source.path`` that renames fields as records stream
past. Dotted paths flatten nested objects. Unmapped fields are kept, so no field is lost.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping
from typing import Any

from de_core.extract.base import Record
from de_core.extract.http_json import get_path

_NON_WORD = re.compile(r"[^0-9a-z]+")


def normalise_header(name: str) -> str:
    """``"Consumer consent provided?"`` -> ``consumer_consent_provided``."""
    return _NON_WORD.sub("_", name.strip().lower()).strip("_")


def canonicalise(record: Mapping[str, Any], field_map: Mapping[str, str]) -> Record:
    """Rename fields per ``field_map`` (canonical name -> dotted source path).

    A renamed top-level source field is removed so the value isn't stored twice; nested
    objects stay in place (flattened copies are added alongside).
    """
    out: Record = dict(record)
    for canonical, path in field_map.items():
        value = get_path(record, path)
        if "." not in path and path != canonical:
            out.pop(path, None)
        out[canonical] = value
    return out


def renamer(field_map: Mapping[str, str]) -> Callable[[Record], Record] | None:
    """A ``record_transform`` for ``field_map``, or ``None`` when there is nothing to rename."""
    if not field_map:
        return None
    frozen = dict(field_map)
    return lambda record: canonicalise(record, frozen)
