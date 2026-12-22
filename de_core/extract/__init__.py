"""Source adapters: read records from a source system and land them in bronze.

``base`` holds the source interface and the factory that picks an adapter by
``source.type``; ``postgres`` reads a relational source from one consistent snapshot with keyset
pagination; ``http_json`` reads paginated REST APIs; ``schema`` fingerprints
responses and tracks drift; ``landing`` writes raw records to bronze; ``runner`` ties
them together and writes the extract log and reconciliation rows.
"""

from de_core.extract.base import BaseSource, Record, create_source, register_source, source_types
from de_core.extract.build import (
    SinglePage,
    build_auth,
    build_bulk_source,
    build_http_source,
    build_paginator,
)
from de_core.extract.fields import canonicalise, normalise_header, renamer
from de_core.extract.file_zip import ZipCsvSource
from de_core.extract.http_json import (
    ApiKeyAuth,
    BearerAuth,
    CallLog,
    CursorPaginator,
    DateSlicing,
    ExtractStats,
    HttpJsonSource,
    HttpPermanentError,
    HttpTransientError,
    OAuthClientCredentials,
    OffsetPaginator,
    PageNumberPaginator,
    Paginator,
    RateLimiter,
)
from de_core.extract.landing import ensure_bronze_table, land_records, record_hash
from de_core.extract.postgres import (
    PostgresSource,
    SourceSnapshot,
    WatermarkWindow,
    build_page_query,
    compute_window,
)
from de_core.extract.runner import ExtractResult, extract_to_bronze
from de_core.extract.schema import DriftReport, SchemaDriftWarning, apply_snapshot, fingerprint

__all__ = [
    "ApiKeyAuth",
    "BaseSource",
    "BearerAuth",
    "CallLog",
    "CursorPaginator",
    "DateSlicing",
    "DriftReport",
    "ExtractResult",
    "ExtractStats",
    "HttpJsonSource",
    "HttpPermanentError",
    "HttpTransientError",
    "OAuthClientCredentials",
    "OffsetPaginator",
    "PageNumberPaginator",
    "Paginator",
    "PostgresSource",
    "RateLimiter",
    "Record",
    "SchemaDriftWarning",
    "SinglePage",
    "SourceSnapshot",
    "WatermarkWindow",
    "ZipCsvSource",
    "apply_snapshot",
    "build_auth",
    "build_bulk_source",
    "build_http_source",
    "build_page_query",
    "build_paginator",
    "canonicalise",
    "compute_window",
    "create_source",
    "ensure_bronze_table",
    "extract_to_bronze",
    "fingerprint",
    "land_records",
    "normalise_header",
    "record_hash",
    "register_source",
    "renamer",
    "source_types",
]
