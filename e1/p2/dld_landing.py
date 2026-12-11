"""DLD landing folder: discover new CSV files, remember them by checksum, archive them.

Files are dropped into ``<root>/<dataset>/`` (``transactions``, ``projects``, ``brokers``).
Each new file is loaded as its own run (:mod:`e1.p2.dld`), then moved to
``<root>/_archive/<dataset>/`` with an atomic rename. ``ctl.landing_file`` remembers every
file by SHA-256, so a file that was loaded once is never loaded again, even if it is dropped
again under another name (it is archived as a duplicate instead).

This module also holds the record step that runs before bronze. It never changes a raw field;
it only *adds* fields:

* ``dld_key`` / ``dld_key_is_hash``: the natural key, or ``h:`` + SHA-256 over a declared set
  of columns when the source leaves the key blank;
* ``<field>_iso``: DLD dates (``DD-MM-YYYY`` and friends) normalised to ``YYYY-MM-DD``;
* ``is_off_plan``: ``true``/``false`` from ``reg_type_en`` (transactions only);

and maps DLD open-data portal headers (``Transaction Number``...) onto the Dubai Pulse names
the pipeline reads, when the Dubai Pulse name is missing.
"""

from __future__ import annotations

import errno
import hashlib
import logging
import os
import re
import shutil
import unicodedata
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import psycopg

from de_core.errors import ConfigError

log = logging.getLogger(__name__)

Record = dict[str, Any]

#: Environment variable that overrides the landing root (default ``data/landing/dld``).
ROOT_ENV = "E1_DLD_LANDING"

REGISTRY_DDL = """
CREATE SCHEMA IF NOT EXISTS ctl;
CREATE TABLE IF NOT EXISTS ctl.landing_file (
    file_sha256    char(64) PRIMARY KEY,
    source         text NOT NULL,
    dataset        text NOT NULL,
    file_name      text NOT NULL,
    size_bytes     bigint NOT NULL,
    status         text NOT NULL CHECK (status IN ('loaded', 'failed')),
    run_id         bigint,
    return_code    smallint,
    rows_landed    bigint,
    archived_path  text,
    error          text,
    first_seen_at  timestamptz NOT NULL DEFAULT now(),
    updated_at     timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS landing_file_dataset_idx ON ctl.landing_file (source, dataset);
"""

SOURCE = "dld"


# --------------------------------------------------------------------------- record step

_DATE_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"^(\d{4})-(\d{1,2})-(\d{1,2})(?:[ T].*)?$"), "ymd"),
    (re.compile(r"^(\d{1,2})-(\d{1,2})-(\d{4})(?:[ T].*)?$"), "dmy"),
    (re.compile(r"^(\d{1,2})/(\d{1,2})/(\d{4})(?:[ T].*)?$"), "dmy"),
    (re.compile(r"^(\d{1,2})\.(\d{1,2})\.(\d{4})$"), "dmy"),
)


def iso_date(value: Any) -> str | None:
    """A DLD date as ``YYYY-MM-DD``; ``None`` for blanks and values that aren't a real date.

    DLD publishes ``DD-MM-YYYY`` (Dubai Pulse) and sometimes ``DD/MM/YYYY``; ISO dates pass
    through. Day-first is assumed for the slash form, unlike the US ``MM/DD/YYYY`` that the
    generic ``parse_date`` transform reads.
    """
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    for pattern, order in _DATE_PATTERNS:
        match = pattern.match(text)
        if match is None:
            continue
        a, b, c = (int(g) for g in match.groups())
        year, month, day = (a, b, c) if order == "ymd" else (c, b, a)
        try:
            return date(year, month, day).isoformat()
        except ValueError:
            return None
    return None


def _norm(value: Any) -> str:
    """Key-part normalisation: NFC, trimmed, case-folded, blanks as empty."""
    if value is None:
        return ""
    return unicodedata.normalize("NFC", str(value)).strip().casefold()


def hash_key(record: Mapping[str, Any], parts: Iterable[str]) -> str:
    """``h:`` + SHA-256 over the normalised ``parts`` fields, joined by a unit separator.

    Deterministic across runs and machines; field order is the declared order.
    """
    joined = "\x1f".join(_norm(record.get(name)) for name in parts)
    return "h:" + hashlib.sha256(joined.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class KeySpec:
    """Where the key comes from: ``natural`` when it holds text, else a hash over ``parts``."""

    natural: str | None
    parts: tuple[str, ...]


@dataclass(frozen=True)
class DatasetSpec:
    """One DLD dataset: its landing folder, pipeline entity and record step."""

    dataset: str
    entity: str
    key: KeySpec | None = None
    date_fields: tuple[str, ...] = ()
    aliases: Mapping[str, str] = field(default_factory=dict)
    derive: Callable[[Record], None] | None = None

    def prepare(self, record: Mapping[str, Any]) -> Record:
        """The record with aliases filled in and derived fields added (raw fields untouched)."""
        out: Record = dict(record)
        for canonical, alias in self.aliases.items():
            if out.get(canonical) in (None, "") and alias in out:
                out[canonical] = out[alias]
        for name in self.date_fields:
            out[f"{name}_iso"] = iso_date(out.get(name))
        if self.key is not None:
            raw_key = out.get(self.key.natural) if self.key.natural else None
            if _norm(raw_key):
                out["dld_key"] = str(raw_key).strip()
                out["dld_key_is_hash"] = "false"
            else:
                out["dld_key"] = hash_key(out, self.key.parts)
                out["dld_key_is_hash"] = "true"
        if self.derive is not None:
            self.derive(out)
        return out


def _off_plan(record: Record) -> None:
    reg = _norm(record.get("reg_type_en"))
    record["is_off_plan"] = None if not reg else ("true" if "off" in reg else "false")


#: DLD open-data portal headers (snake_cased) -> the Dubai Pulse names the pipeline reads.
#: The portal headings are verified on dubailand.gov.ae; the mapping onto Dubai Pulse fields
#: is our reading of them: confirm on first pull.
TRANSACTION_ALIASES: Mapping[str, str] = {
    "transaction_id": "transaction_number",
    "instance_date": "transaction_date",
    "trans_group_en": "transaction_type",
    "procedure_name_en": "transaction_sub_type",
    "reg_type_en": "registration_type",
    "property_usage_en": "usage",
    "area_name_en": "area",
    "property_type_en": "property_type",
    "property_sub_type_en": "property_sub_type",
    "actual_worth": "amount",
    "procedure_area": "transaction_size_sq_m",
    "rooms_en": "room_s",
    "nearest_metro_en": "nearest_metro",
    "nearest_mall_en": "nearest_mall",
    "nearest_landmark_en": "nearest_landmark",
    "master_project_en": "master_project",
    "project_name_en": "project",
}

#: Dubai Pulse ``dld_projects-open`` names -> the portal headings the pipeline reads.
PROJECT_ALIASES: Mapping[str, str] = {
    "start_date": "project_start_date",
    "end_date": "project_end_date",
    "project_name": "project_name_en",
    "developer_name": "developer_name_en",
}

DATASETS: Mapping[str, DatasetSpec] = {
    "transactions": DatasetSpec(
        dataset="transactions",
        entity="transaction",
        key=KeySpec(
            natural="transaction_id",
            # No transaction id: the registration's own facts identify it.
            parts=(
                "instance_date",
                "procedure_id",
                "trans_group_en",
                "area_id",
                "project_number",
                "building_name_en",
                "property_sub_type_en",
                "procedure_area",
                "actual_worth",
            ),
        ),
        date_fields=("instance_date",),
        aliases=TRANSACTION_ALIASES,
        derive=_off_plan,
    ),
    "projects": DatasetSpec(
        dataset="projects",
        entity="project",
        date_fields=(
            "start_date",
            "end_date",
            "adoption_date",
            "inspection_date",
            "completion_date",
        ),
        aliases=PROJECT_ALIASES,
    ),
    "brokers": DatasetSpec(
        dataset="brokers",
        entity="broker",
        key=KeySpec(
            natural="broker_number",
            parts=("broker_name_en", "real_estate_office_name_en", "license_start_date"),
        ),
        date_fields=("license_start_date", "license_end_date"),
    ),
}


def dataset_spec(dataset: str) -> DatasetSpec:
    try:
        return DATASETS[dataset]
    except KeyError:
        known = ", ".join(sorted(DATASETS))
        raise ConfigError(f"unknown DLD dataset {dataset!r} ({known})") from None


# --------------------------------------------------------------------------- landing files


@dataclass(frozen=True)
class LandingFile:
    """A file waiting in the landing folder."""

    dataset: str
    path: Path
    sha256: str
    size_bytes: int


def landing_root(root: str | Path | None = None, repo: Path | None = None) -> Path:
    """The landing root: ``root``, else ``$E1_DLD_LANDING``, else ``<repo>/data/landing/dld``."""
    if root is not None:
        return Path(root)
    env = os.environ.get(ROOT_ENV)
    if env:
        return Path(env)
    base = repo or Path(__file__).resolve().parents[2]
    return base / "data" / "landing" / "dld"


def sha256_file(path: Path, chunk_size: int = 1 << 20) -> str:
    """SHA-256 of a file, read in chunks."""
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(chunk_size):
            digest.update(chunk)
    return digest.hexdigest()


def _is_candidate(path: Path, pattern: re.Pattern[str]) -> bool:
    name = path.name
    if name.startswith((".", "~")) or name.endswith((".part", ".tmp")):
        return False  # hidden, editor or in-flight files
    return path.is_file() and bool(pattern.search(name))


def discover(root: Path, dataset: str, pattern: str = r"\.csv$") -> list[LandingFile]:
    """Files in ``<root>/<dataset>/`` matching ``pattern`` (case-insensitive), oldest name first.

    Partly written files (``.part``/``.tmp``), hidden files and sub-folders are skipped, so a
    producer can write ``x.csv.part`` and rename it to ``x.csv`` when done.
    """
    dataset_spec(dataset)
    folder = root / dataset
    if not folder.is_dir():
        return []
    rx = re.compile(pattern, re.IGNORECASE)
    files = sorted((p for p in folder.iterdir() if _is_candidate(p, rx)), key=lambda p: p.name)
    return [LandingFile(dataset, p, sha256_file(p), p.stat().st_size) for p in files]


def ensure_registry(conn: psycopg.Connection) -> None:
    """Create ``ctl.landing_file`` if missing (idempotent)."""
    with conn.transaction():
        conn.execute(REGISTRY_DDL.encode())


def loaded_checksums(conn: psycopg.Connection, checksums: Iterable[str]) -> set[str]:
    """Which of ``checksums`` were already loaded successfully."""
    wanted = list(checksums)
    if not wanted:
        return set()
    rows = conn.execute(
        "SELECT file_sha256 FROM ctl.landing_file WHERE status = 'loaded' "
        "AND file_sha256 = ANY(%s)",
        (wanted,),
    ).fetchall()
    return {str(r[0]) for r in rows}


def record_file(
    conn: psycopg.Connection,
    file: LandingFile,
    *,
    status: str,
    run_id: int | None = None,
    return_code: int | None = None,
    rows_landed: int | None = None,
    archived_path: Path | None = None,
    error: str | None = None,
) -> None:
    """Insert or update the registry row for ``file`` (keyed by checksum)."""
    with conn.transaction():
        conn.execute(
            "INSERT INTO ctl.landing_file (file_sha256, source, dataset, file_name, size_bytes, "
            "status, run_id, return_code, rows_landed, archived_path, error) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) "
            "ON CONFLICT (file_sha256) DO UPDATE SET status = EXCLUDED.status, "
            "file_name = EXCLUDED.file_name, run_id = EXCLUDED.run_id, "
            "return_code = EXCLUDED.return_code, rows_landed = EXCLUDED.rows_landed, "
            "archived_path = EXCLUDED.archived_path, error = EXCLUDED.error, updated_at = now()",
            (
                file.sha256,
                SOURCE,
                file.dataset,
                file.path.name,
                file.size_bytes,
                status,
                run_id,
                return_code,
                rows_landed,
                str(archived_path) if archived_path else None,
                error[:2000] if error else None,
            ),
        )


def archive_path(root: Path, file: LandingFile, *, duplicate: bool = False) -> Path:
    """``<root>/_archive/<dataset>[/duplicates]/<yyyymmdd>__<sha12>__<name>``."""
    folder = root / "_archive" / file.dataset
    if duplicate:
        folder = folder / "duplicates"
    stamp = datetime.now(UTC).strftime("%Y%m%d")
    return folder / f"{stamp}__{file.sha256[:12]}__{file.path.name}"


def move_atomic(src: Path, dest: Path) -> Path:
    """Move ``src`` to ``dest`` so ``dest`` appears complete or not at all.

    Same filesystem: one ``os.replace`` (an atomic rename). Across filesystems: copy to
    ``dest.part`` in the target folder, ``os.replace`` it into place, then remove ``src``.
    """
    dest.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.replace(src, dest)
    except OSError as exc:
        if exc.errno != errno.EXDEV:
            raise
        part = dest.with_name(dest.name + ".part")
        shutil.copy2(src, part)
        os.replace(part, dest)
        src.unlink()
    return dest


def archive(root: Path, file: LandingFile, *, duplicate: bool = False) -> Path:
    """Move a processed landing file into the archive and return its new path."""
    return move_atomic(file.path, archive_path(root, file, duplicate=duplicate))


def pending_files(
    conn: psycopg.Connection, root: Path, dataset: str
) -> tuple[list[LandingFile], list[LandingFile]]:
    """``(new, duplicates)``: files never loaded, and files whose checksum was loaded before.

    Two files with the same checksum in one drop count once: the first is new, the rest are
    duplicates.
    """
    files = discover(root, dataset)
    done = loaded_checksums(conn, (f.sha256 for f in files))
    new: list[LandingFile] = []
    duplicates: list[LandingFile] = []
    seen: set[str] = set()
    for f in files:
        if f.sha256 in done or f.sha256 in seen:
            duplicates.append(f)
        else:
            seen.add(f.sha256)
            new.append(f)
    return new, duplicates
