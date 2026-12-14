"""GLEIF golden copy loads for P5: LEI records, relationship records and the parent hierarchy.

Flow for each file type (``lei2`` for Level 1 LEI records, ``rr`` for Level 2 relationships):

1. Pick the file: the full golden copy on the first load, else the smallest delta file that
   covers the time since the last loaded publish (IntraDay 8 h, LastDay 24 h, LastWeek 7 days,
   LastMonth 31 days), else the full file again.
2. Resolve the Golden Copy Download API URL to the published storage file without
   downloading it (the API answers with a redirect; the file name carries the publish id).
3. Stream the ZIP to a temporary file in chunks and read the CSV row by row
   (:class:`~de_core.extract.file_zip.ZipCsvSource`), so the file is never held in memory.
4. Keep only the rows P5 needs, as they stream past: LEI records whose legal or headquarters
   address is in the US or the UAE and that changed since the last load (minus an overlap);
   relationship records of a consolidation type that touch a kept LEI.
5. Land them in bronze and MERGE into silver as one audited run; record the file in
   ``ctl.gleif_load``.

``build_hierarchy`` then walks the direct-parent chain per LEI (``sql/e1/p5/refresh``).

Verified against GLEIF documentation: the download API URL patterns and delta types, the
redirect to ``/storage/golden-copy-files/...``, the LEI-CDF element names, and the CSV headers
``LEI``, ``Entity.LegalName``, ``Entity.LegalAddress.Country`` and
``Entity.HeadquartersAddress.Country``. The other CSV header spellings, and whether the
redirect target always carries the publish id in its name, are to confirm on the first pull.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, Literal

import httpx
import psycopg
from psycopg import sql

from de_core.config.apply import apply as apply_config
from de_core.config.loader import LoadedConfig
from de_core.config.models import ResolvedEntity
from de_core.db import connect
from de_core.errors import ConfigError, PermanentSourceError, ReturnCode
from de_core.extract.base import BaseSource, Record
from de_core.extract.fields import renamer
from de_core.extract.file_zip import ZipCsvSource
from de_core.extract.http_json import ExtractStats, raise_for_status
from de_core.pipeline import ensure_entity_tables, ensure_helpers
from de_core.pipeline.sqlfiles import apply_sql_dir, run_sql_file
from e1.p2.common import target_dsn
from e1.p2.dld import run_source
from e1.p5.common import load_pipeline, sql_path

log = logging.getLogger(__name__)

SOURCE = "gleif"
GOLDEN_COPY_API = "https://goldencopy.gleif.org/api/v2/golden-copies/publishes"

FileType = Literal["lei2", "rr"]
DeltaType = Literal["IntraDay", "LastDay", "LastWeek", "LastMonth"]

#: Entity name in pipeline.yaml -> golden copy file type.
FILE_TYPES: dict[str, FileType] = {"lei_entity": "lei2", "lei_relationship": "rr"}

#: Each delta file covers changes published within this window before its publish.
DELTA_WINDOWS: tuple[tuple[DeltaType, timedelta], ...] = (
    ("IntraDay", timedelta(hours=8)),
    ("LastDay", timedelta(hours=24)),
    ("LastWeek", timedelta(days=7)),
    ("LastMonth", timedelta(days=31)),
)

#: Legal or headquarters address countries kept (ISO 3166-1 alpha-2).
COUNTRIES = frozenset({"US", "AE"})

#: Relationship types kept, mapped to silver's values; every other type is dropped on read.
RELATIONSHIP_TYPES = {
    "IS_DIRECTLY_CONSOLIDATED_BY": "direct_parent",
    "IS_ULTIMATELY_CONSOLIDATED_BY": "ultimate_parent",
}

#: Changed-since filter overlap, so records updated around the last load are re-read.
WATERMARK_OVERLAP = timedelta(days=1)

#: ``entity_otherentitynames_otherentityname_1`` .. ``_5`` (but not ``_1_type`` and the like).
_OTHER_NAME = re.compile(r"^entity_otherentitynames_otherentityname_(\d+)$")
_PUBLISH = re.compile(r"(\d{8})-(\d{4})")


# --------------------------------------------------------------------------- pure helpers


def download_url(
    file_type: FileType,
    publish: str = "latest",
    fmt: Literal["csv", "json", "xml"] = "csv",
    delta: DeltaType | None = None,
) -> str:
    """Golden Copy Download API URL: ``.../publishes/{type}/{publish}.{fmt}[?delta=...]``."""
    url = f"{GOLDEN_COPY_API}/{file_type}/{publish}.{fmt}"
    return f"{url}?delta={delta}" if delta else url


def choose_delta(
    last_published: datetime | None, now: datetime, margin: timedelta = timedelta(hours=1)
) -> DeltaType | None:
    """The smallest delta file covering ``now - last_published``; ``None`` means full file.

    ``margin`` allows for the latest publish being a little older than ``now``.
    """
    if last_published is None:
        return None
    gap = now - last_published
    for delta, window in DELTA_WINDOWS:
        if gap + margin <= window:
            return delta
    return None


def parse_publish(text: str | None) -> tuple[str, datetime] | None:
    """``("20240601-0800", 2024-06-01 08:00 UTC)`` from a URL or file name, if present."""
    if not text:
        return None
    match = _PUBLISH.search(text)
    if not match:
        return None
    day, hhmm = match.groups()
    try:
        moment = datetime.strptime(day + hhmm, "%Y%m%d%H%M").replace(tzinfo=UTC)
    except ValueError:
        return None
    return f"{day}-{hhmm}", moment


def lei_check_ok(lei: str | None) -> bool:
    """ISO 17442 (ISO 7064 MOD 97-10): 20 alphanumerics whose numeric form mod 97 is 1."""
    if not lei:
        return False
    value = lei.strip().upper()
    if len(value) != 20 or not value.isalnum():
        return False
    digits = "".join(str(int(ch, 36)) for ch in value)
    return int(digits) % 97 == 1


def parse_update(value: Any) -> datetime | None:
    """``Registration.LastUpdateDate`` (ISO 8601, with or without offset) as UTC."""
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    try:
        moment = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    return moment if moment.tzinfo else moment.replace(tzinfo=UTC)


def prepare_lei_record(record: Record) -> Record:
    """Derived fields for one LEI record, after the field map has run.

    ``other_names`` collects ``Entity.OtherEntityNames.OtherEntityName.N`` in order;
    ``entity_status_clean`` turns the CDF ``NULL`` code into a missing value;
    ``lei_check_ok`` validates the check digits (rule G01).
    """
    out = dict(record)
    numbered = []
    for key, value in record.items():
        m = _OTHER_NAME.match(key)
        if m and value is not None and str(value).strip():
            numbered.append((int(m.group(1)), str(value).strip()))
    out["other_names"] = [name for _, name in sorted(numbered)] or None
    status = str(record.get("entity_status") or "").strip().upper()
    out["entity_status_clean"] = None if status in {"", "NULL"} else status
    out["lei_check_ok"] = "true" if lei_check_ok(record.get("lei")) else "false"
    return out


def prepare_relationship(record: Record) -> Record:
    """Map the CDF relationship type to ``direct_parent`` / ``ultimate_parent`` (else None)."""
    out = dict(record)
    raw = str(record.get("relationship_type_raw") or "").strip().upper()
    out["relationship_type"] = RELATIONSHIP_TYPES.get(raw)
    return out


def _country(value: Any) -> str:
    return str(value or "").strip().upper()


def in_scope(record: Record) -> bool:
    """True when the legal or headquarters address is in the US or the UAE."""
    return _country(record.get("legal_country")) in COUNTRIES or (
        _country(record.get("hq_country")) in COUNTRIES
    )


def changed_since(record: Record, since: datetime | None) -> bool:
    """True when ``last_update_date`` is after ``since`` (or either is unknown)."""
    if since is None:
        return True
    updated = parse_update(record.get("last_update_date"))
    return updated is None or updated > since


def relationship_in_scope(record: Record, leis: frozenset[str] | None) -> bool:
    """A consolidation relationship touching a kept LEI (any, when ``leis`` is None)."""
    if record.get("relationship_type") is None:
        return False
    if leis is None:
        return True
    child = str(record.get("child_lei") or "").strip().upper()
    parent = str(record.get("parent_lei") or "").strip().upper()
    return child in leis or parent in leis


# --------------------------------------------------------------------------- sources


@dataclass(kw_only=True)
class FilteredSource(BaseSource):
    """Rows of ``inner`` that pass ``keep``, streamed one at a time.

    ``stats`` reports the kept rows as the source total (what bronze should hold);
    ``rows_read`` counts every row of the file.
    """

    inner: ZipCsvSource
    keep: Callable[[Record], bool]
    stats: ExtractStats = field(default_factory=ExtractStats, init=False)
    rows_read: int = field(default=0, init=False)

    reconciliation_layer = "file"

    @property
    def source_ref(self) -> str:
        return self.inner.source_ref

    def read(self) -> Iterator[Record]:
        self.stats = ExtractStats()
        self.rows_read = 0
        for record in self.inner.read():
            self.rows_read += 1
            if self.keep(record):
                self.stats.records += 1
                yield record
        inner = self.inner.stats
        self.stats.raw_records = self.rows_read
        self.stats.http_calls = inner.http_calls
        self.stats.calls = list(inner.calls)
        self.stats.source_reported_total = self.stats.records


@dataclass(frozen=True)
class Publish:
    """A resolved golden copy file."""

    file_type: FileType
    url: str
    publish_id: str
    published_at: datetime | None
    delta: DeltaType | None


def resolve_publish(
    file_type: FileType,
    delta: DeltaType | None,
    *,
    transport: httpx.BaseTransport | None = None,
    timeout: float = 60.0,
) -> Publish:
    """Resolve the download API URL to the published file without downloading it.

    The API redirects (302) to ``/storage/golden-copy-files/...``; the target's name carries
    the publish id (``20220601-0000-gleif-goldencopy-lei2-golden-copy.csv.zip``). A direct
    200 answer is accepted too, using ``Content-Disposition`` or the URL for the publish id.
    """
    url = download_url(file_type, delta=delta)
    with (
        httpx.Client(transport=transport, timeout=timeout, follow_redirects=False) as client,
        client.stream("GET", url) as response,
    ):
        if response.is_redirect:
            target = response.headers.get("location")
            if not target:
                raise PermanentSourceError(f"{url}: redirect without a Location header")
            final = str(httpx.URL(url).join(target))
            hint = final
        else:
            raise_for_status(response)
            final = url
            hint = response.headers.get("content-disposition") or url
    parsed = parse_publish(hint)
    publish_id, published_at = parsed if parsed else ("latest", None)
    return Publish(file_type, final, publish_id, published_at, delta)


def file_source(
    entity: ResolvedEntity,
    url: str,
    *,
    prepare_record: Callable[[Record], Record],
    keep: Callable[[Record], bool],
    transport: httpx.BaseTransport | None = None,
    chunk_size: int = 1 << 20,
) -> FilteredSource:
    """The golden copy CSV of ``entity`` at ``url`` (a URL or a local path), filtered."""
    bulk = entity.bulk
    if bulk is None:
        raise ConfigError(f"entity {entity.name!r} has no bulk settings")
    rename = renamer(bulk.field_map)

    def transform(record: Record) -> Record:
        return prepare_record(rename(record) if rename else record)

    is_remote = url.startswith(("http://", "https://"))
    inner = ZipCsvSource(
        url=url if is_remote else None,
        path=None if is_remote else url,
        member=bulk.member,
        encoding=bulk.encoding,
        delimiter=bulk.delimiter,
        transport=transport,
        chunk_size=chunk_size,
        record_transform=transform,
    )
    return FilteredSource(inner=inner, keep=keep)


# --------------------------------------------------------------------------- state


def ensure_objects(conn: psycopg.Connection, loaded: LoadedConfig) -> None:
    """Apply the config to ``ctl``, ensure entity tables, P5 DDL and (when present) DLD views."""
    apply_config(conn, loaded)
    with conn.transaction():
        ensure_helpers(conn)
        for entity in loaded.config.resolved_entities():
            if entity.entity.enabled:
                ensure_entity_tables(conn, entity, payload_bronze=True)
    apply_sql_dir(conn, sql_path("ddl"))
    ensure_dld_views(conn)


def ensure_dld_views(conn: psycopg.Connection) -> bool:
    """Create the P5 views over P2's DLD tables once both exist; returns whether it did."""
    row = conn.execute(
        "SELECT to_regclass('silver.dld_developer') IS NOT NULL "
        "AND to_regclass('silver.dld_broker') IS NOT NULL"
    ).fetchone()
    if not (row and row[0]):
        log.info("DLD silver tables not built yet; P5 DLD views skipped")
        return False
    with conn.transaction():
        run_sql_file(conn, sql_path("views/dld_parties.sql"))
    return True


def last_published(conn: psycopg.Connection, file_type: FileType) -> datetime | None:
    """Publish time of the newest file of ``file_type`` that loaded successfully."""
    row = conn.execute(
        "SELECT max(published_at) FROM ctl.gleif_load "
        "WHERE file_type = %s AND return_code IN (0, 1, 2)",
        (file_type,),
    ).fetchone()
    return row[0] if row else None


def silver_watermark(conn: psycopg.Connection, table: str) -> datetime | None:
    """Newest ``last_update_ts`` in a silver table (None when empty)."""
    schema, _, name = table.partition(".")
    row = conn.execute(
        sql.SQL("SELECT max(last_update_ts) FROM {}").format(sql.Identifier(schema, name))
    ).fetchone()
    return row[0] if row else None


def kept_leis(conn: psycopg.Connection) -> frozenset[str]:
    """Every LEI in silver.lei_entity, for filtering relationship records."""
    rows = conn.execute("SELECT lei::text FROM silver.lei_entity WHERE NOT is_deleted").fetchall()
    return frozenset(r[0].strip() for r in rows)


def record_load(
    conn: psycopg.Connection,
    publish: Publish,
    *,
    run_id: int,
    rows_read: int,
    rows_kept: int,
    code: ReturnCode,
) -> None:
    conn.execute(
        "INSERT INTO ctl.gleif_load (file_type, publish_id, published_at, delta_type, "
        "source_url, run_id, rows_read, rows_kept, return_code) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s) "
        "ON CONFLICT (file_type, publish_id, run_id) DO NOTHING",
        (
            publish.file_type,
            publish.publish_id,
            publish.published_at,
            publish.delta,
            publish.url,
            run_id,
            rows_read,
            rows_kept,
            int(code),
        ),
    )


# --------------------------------------------------------------------------- loads


@dataclass(frozen=True)
class GleifRun:
    """Outcome of loading one golden copy file into one entity."""

    entity: str
    publish: Publish
    run_id: int
    return_code: ReturnCode
    rows_read: int
    landed: int
    merged: int


def load_entity(
    conn: psycopg.Connection,
    loaded: LoadedConfig,
    entity_name: str,
    *,
    publish: Publish | None = None,
    now: datetime | None = None,
    force_full: bool = False,
    transport: httpx.BaseTransport | None = None,
    chunk_size: int = 1 << 20,
) -> GleifRun:
    """Load one golden copy file (resolved here unless ``publish`` is given) into an entity."""
    if entity_name not in FILE_TYPES:
        raise ConfigError(f"unknown GLEIF entity {entity_name!r} ({', '.join(FILE_TYPES)})")
    file_type = FILE_TYPES[entity_name]
    entity = loaded.config.entity(entity_name)
    assert entity.entity.silver is not None
    moment = now or datetime.now(UTC)
    if publish is None:
        delta = None if force_full else choose_delta(last_published(conn, file_type), moment)
        publish = resolve_publish(file_type, delta, transport=transport)

    watermark = silver_watermark(conn, entity.entity.silver)
    since = watermark - WATERMARK_OVERLAP if watermark else None
    keep: Callable[[Record], bool]
    prepare_record: Callable[[Record], Record]
    if file_type == "lei2":
        prepare_record = prepare_lei_record

        def keep(record: Record) -> bool:
            return in_scope(record) and changed_since(record, since)
    else:
        prepare_record = prepare_relationship
        leis = kept_leis(conn)

        def keep(record: Record) -> bool:
            return relationship_in_scope(record, leis) and changed_since(record, since)

    source = file_source(
        entity,
        publish.url,
        prepare_record=prepare_record,
        keep=keep,
        transport=transport,
        chunk_size=chunk_size,
    )
    params = {
        "entity": entity_name,
        "mode": "bulk",
        "step": "load",
        "file_type": file_type,
        "publish_id": publish.publish_id,
        "delta": publish.delta or "full",
    }
    run_id, code, extracted, silver = run_source(
        conn, loaded, entity, source, mode=file_type, params=params
    )
    landed = extracted.landed if extracted else 0
    record_load(
        conn, publish, run_id=run_id, rows_read=source.rows_read, rows_kept=landed, code=code
    )
    log.info(
        "golden copy file loaded",
        extra={
            "entity": entity_name,
            "publish_id": publish.publish_id,
            "delta": publish.delta or "full",
            "rows_read": source.rows_read,
            "landed": landed,
            "return_code": int(code),
        },
    )
    return GleifRun(
        entity_name,
        publish,
        run_id,
        code,
        source.rows_read,
        landed,
        silver.merged if silver else 0,
    )


def build_hierarchy(conn: psycopg.Connection, *, run_id: int, max_depth: int = 20) -> int:
    """Rebuild silver.lei_hierarchy; returns the number of LEIs written."""
    with conn.transaction():
        run_sql_file(
            conn, sql_path("refresh/lei_hierarchy.sql"), {"run_id": run_id, "max_depth": max_depth}
        )
        row = conn.execute("SELECT count(*) FROM silver.lei_hierarchy").fetchone()
    return int(row[0]) if row else 0


# --------------------------------------------------------------------------- task callables


def load_lei_records(dsn: str | None = None, force_full: bool = False, **_: Any) -> int:
    """Airflow callable: LEI records (lei2) into silver.lei_entity. Returns a return code."""
    loaded = load_pipeline(SOURCE)
    with connect(target_dsn(dsn), autocommit=True) as conn:
        ensure_objects(conn, loaded)
        return int(load_entity(conn, loaded, "lei_entity", force_full=force_full).return_code)


def load_relationships(dsn: str | None = None, force_full: bool = False, **_: Any) -> int:
    """Airflow callable: relationship records (rr) into silver.lei_relationship."""
    loaded = load_pipeline(SOURCE)
    with connect(target_dsn(dsn), autocommit=True) as conn:
        ensure_objects(conn, loaded)
        return int(load_entity(conn, loaded, "lei_relationship", force_full=force_full).return_code)


def refresh_hierarchy(dsn: str | None = None, run_id: int | None = None, **_: Any) -> int:
    """Airflow callable: rebuild silver.lei_hierarchy after both loads."""
    with connect(target_dsn(dsn), autocommit=True) as conn:
        apply_sql_dir(conn, sql_path("ddl"))
        mark = run_id
        if mark is None:
            row = conn.execute("SELECT coalesce(max(run_id), 0) FROM ctl.gleif_load").fetchone()
            mark = int(row[0]) if row else 0
        written = build_hierarchy(conn, run_id=mark)
    return int(ReturnCode.SUCCESS if written else ReturnCode.NO_NEW_DATA)
