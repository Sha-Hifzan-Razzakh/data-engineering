"""Read source metadata from the catalog and decide which tables and columns to use."""

from de_core.metadata.discovery import (
    ColumnInfo,
    SchemaDiff,
    compare_schema,
    discover_tables,
    filter_columns,
    projection,
    read_columns,
    read_primary_key,
)

__all__ = [
    "ColumnInfo",
    "SchemaDiff",
    "compare_schema",
    "discover_tables",
    "filter_columns",
    "projection",
    "read_columns",
    "read_primary_key",
]
