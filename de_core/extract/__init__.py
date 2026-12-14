"""Source adapters: read records from a source system so they can land in bronze.

``base`` holds the source interface and the factory that picks an adapter by ``source.type``;
``postgres`` reads a relational source from one consistent snapshot with keyset pagination.
"""

from de_core.extract.base import BaseSource, Record, create_source, register_source, source_types
from de_core.extract.postgres import (
    PostgresSource,
    SourceSnapshot,
    WatermarkWindow,
    build_page_query,
    compute_window,
)

__all__ = [
    "BaseSource",
    "PostgresSource",
    "Record",
    "SourceSnapshot",
    "WatermarkWindow",
    "build_page_query",
    "compute_window",
    "create_source",
    "register_source",
    "source_types",
]
