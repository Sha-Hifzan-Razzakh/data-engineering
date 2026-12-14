"""Step 1 of counterparty matching: one standardised name record per source name.

Pure functions turn a raw name into ``name_std`` and ``name_tokens``; ``load_source_names``
reads every enabled source from silver and ``write_match_names`` refreshes
``silver.match_name``. Everything is deterministic: the same inputs give the same rows.
"""

from __future__ import annotations

import logging
import re
import unicodedata
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

import psycopg
from psycopg import sql
from psycopg.rows import dict_row

from e1.p5.match_config import MatchConfig, SourceConfig, StandardiseConfig

log = logging.getLogger(__name__)

_DROP = re.compile("[.'`\u2019]")  # removed without a gap: N.A. -> NA, L.L.C. -> LLC
_PUNCT = re.compile(r"[^\w\s]", re.UNICODE)  # everything else becomes a space
_SPACES = re.compile(r"\s+")
_DANGLING = ("AND",)  # left behind when a suffix such as "& CO" is removed


@dataclass(frozen=True, order=True)
class NameRecord:
    """One name of one source record (variant 0 is the main name)."""

    source: str
    source_key: str
    variant_no: int
    name_raw: str
    name_std: str
    name_tokens: tuple[str, ...]
    country: str | None = None
    region: str | None = None
    city: str | None = None
    website_domain: str | None = None
    lei: str | None = None
    fdic_cert: int | None = None
    registry_id: str | None = None

    @property
    def entity(self) -> str:
        """``source:source_key``, the identity pairs are built on."""
        return f"{self.source}:{self.source_key}"

    @property
    def first_token(self) -> str:
        return self.name_tokens[0] if self.name_tokens else ""

    @property
    def second_token(self) -> str:
        return self.name_tokens[1] if len(self.name_tokens) > 1 else ""

    @property
    def block_key(self) -> str:
        """First token plus country, e.g. ``CITIBANK|US``."""
        return f"{self.first_token}|{self.country or '??'}"


@dataclass(frozen=True)
class Standardiser:
    """Compiled standardisation rules from the config."""

    upper: bool
    strip_punctuation: bool
    replace: tuple[tuple[str, str], ...]
    suffixes: tuple[tuple[str, ...], ...]  # longest first
    stop_words: frozenset[str] = field(default_factory=frozenset)

    @classmethod
    def from_config(cls, cfg: StandardiseConfig) -> Standardiser:
        base = cls(cfg.upper, cfg.strip_punctuation, tuple(cfg.replace.items()), (), frozenset())
        suffixes = {tuple(base._clean(s).split()) for s in cfg.drop_suffixes}
        ordered = tuple(sorted((s for s in suffixes if s), key=lambda s: (-len(s), s)))
        stops = frozenset(base._clean(w) for w in cfg.stop_words)
        return cls(cfg.upper, cfg.strip_punctuation, tuple(cfg.replace.items()), ordered, stops)

    def _clean(self, raw: str) -> str:
        text = unicodedata.normalize("NFKC", raw)
        if self.upper:
            text = text.upper()
        for old, new in self.replace:
            text = text.replace(old.upper() if self.upper else old, new)
        if self.strip_punctuation:
            text = _DROP.sub("", text)
            text = _PUNCT.sub(" ", text)
        return _SPACES.sub(" ", text).strip()

    def name_std(self, raw: str | None) -> str:
        """Upper case, punctuation removed, ``&`` -> AND, legal suffixes dropped from the end."""
        cleaned = self._clean(raw or "")
        words = cleaned.split()
        changed = True
        while changed and words:
            changed = False
            for suffix in self.suffixes:
                n = len(suffix)
                if len(words) > n and tuple(words[-n:]) == suffix:
                    words = words[:-n]
                    changed = True
                    break
            if words and len(words) > 1 and words[-1] in _DANGLING:
                words = words[:-1]
                changed = True
        return " ".join(words) if words else cleaned

    def tokens(self, name_std: str) -> tuple[str, ...]:
        """Split on spaces, stop words removed (all tokens kept if that would empty the name)."""
        words = name_std.split()
        kept = tuple(w for w in words if w not in self.stop_words)
        return kept or tuple(words)


def normalise_region(value: str | None) -> str | None:
    """``US-SD`` -> ``SD`` (ISO 3166-2 from GLEIF), upper case, blank -> None."""
    if value is None:
        return None
    text = value.strip().upper()
    if not text:
        return None
    if len(text) > 3 and text[2] == "-":
        text = text[3:]
    return text


def normalise_city(value: str | None) -> str | None:
    if value is None:
        return None
    text = _SPACES.sub(" ", value.strip().upper())
    return text or None


def website_domain(value: str | None) -> str | None:
    """``https://www.Bank.com/x`` -> ``bank.com``."""
    if not value or not value.strip():
        return None
    text = value.strip().lower()
    text = re.sub(r"^[a-z][a-z0-9+.-]*://", "", text)
    text = text.split("/", 1)[0].split("?", 1)[0].split(":", 1)[0]
    if text.startswith("www."):
        text = text[4:]
    return text or None


def build_records(
    rows: Iterable[Mapping[str, Any]], source: str, std: Standardiser
) -> list[NameRecord]:
    """Rows with ``source_key``, ``name`` and optional ``other_names`` and location/identifier
    columns -> one record per non-blank name, de-duplicated per standardised name."""
    out: list[NameRecord] = []
    for row in rows:
        key = row.get("source_key")
        if key is None or str(key).strip() == "":
            continue
        names = [row.get("name"), *(row.get("other_names") or [])]
        seen: set[str] = set()
        variant = 0
        for raw in names:
            if raw is None or not str(raw).strip():
                continue
            name_std = std.name_std(str(raw))
            if not name_std or name_std in seen:
                continue
            seen.add(name_std)
            cert = row.get("fdic_cert")
            out.append(
                NameRecord(
                    source=source,
                    source_key=str(key).strip(),
                    variant_no=variant,
                    name_raw=str(raw),
                    name_std=name_std,
                    name_tokens=std.tokens(name_std),
                    country=(str(row["country"]).strip().upper() or None)
                    if row.get("country")
                    else None,
                    region=normalise_region(row.get("region")),
                    city=normalise_city(row.get("city")),
                    website_domain=website_domain(row.get("website")),
                    lei=(str(row["lei"]).strip().upper() or None) if row.get("lei") else None,
                    fdic_cert=int(cert) if cert not in (None, "") else None,
                    registry_id=(str(row["registry_id"]).strip() or None)
                    if row.get("registry_id")
                    else None,
                )
            )
            variant += 1
    return sorted(out)


# --------------------------------------------------------------------------- database

# One query per source. Each returns source_key, name, other_names, country, region, city,
# website, lei, fdic_cert, registry_id. ``{deleted}`` becomes a soft-delete filter when the
# table has ``is_deleted``.
SOURCE_QUERIES: dict[str, str] = {
    "cfpb": (
        "SELECT DISTINCT company_name AS source_key, company_name AS name, "
        "NULL::text[] AS other_names, 'US' AS country, NULL::text AS region, NULL::text AS city, "
        "NULL::text AS website, NULL::text AS lei, NULL::integer AS fdic_cert, "
        "NULL::text AS registry_id FROM silver.complaint WHERE company_name IS NOT NULL {deleted}"
    ),
    "fdic": (
        "SELECT cert::text AS source_key, name, NULL::text[] AS other_names, 'US' AS country, "
        "state_code AS region, city, website, NULL::text AS lei, cert AS fdic_cert, "
        "NULL::text AS registry_id FROM silver.bank_institution WHERE TRUE {deleted}"
    ),
    "gleif": (
        "SELECT lei::text AS source_key, legal_name AS name, other_names, "
        "legal_country AS country, legal_region AS region, legal_city AS city, "
        "NULL::text AS website, lei::text AS lei, NULL::integer AS fdic_cert, "
        "registration_authority_entity_id AS registry_id FROM silver.lei_entity "
        "WHERE TRUE {filter} {deleted}"
    ),
    "dld_developer": (
        "SELECT developer_id::text AS source_key, name_en AS name, NULL::text[] AS other_names, "
        "'AE' AS country, 'DUBAI' AS region, 'DUBAI' AS city, NULL::text AS website, "
        "NULL::text AS lei, NULL::integer AS fdic_cert, NULL::text AS registry_id "
        "FROM silver.v_p5_dld_developer WHERE name_en IS NOT NULL"
    ),
    # DLD has no office id in P2 yet: the upper-cased office name is the key.
    "dld_office": (
        "SELECT DISTINCT office_name_upper AS source_key, office_name AS name, "
        "NULL::text[] AS other_names, 'AE' AS country, 'DUBAI' AS region, 'DUBAI' AS city, "
        "NULL::text AS website, NULL::text AS lei, NULL::integer AS fdic_cert, "
        "NULL::text AS registry_id FROM silver.v_p5_dld_broker WHERE office_name IS NOT NULL"
    ),
}


def _relation(conn: psycopg.Connection, qualified: str) -> bool:
    row = conn.execute("SELECT to_regclass(%s) IS NOT NULL", (qualified,)).fetchone()
    return bool(row and row[0])


def _has_column(conn: psycopg.Connection, qualified: str, column: str) -> bool:
    schema, _, table = qualified.partition(".")
    row = conn.execute(
        "SELECT 1 FROM information_schema.columns "
        "WHERE table_schema = %s AND table_name = %s AND column_name = %s",
        (schema, table, column),
    ).fetchone()
    return row is not None


def source_query(conn: psycopg.Connection, source: SourceConfig) -> sql.SQL | None:
    """The SELECT for one source, or None (with a warning) if its table doesn't exist yet."""
    template = SOURCE_QUERIES.get(source.name)
    if template is None:
        raise KeyError(f"no source query for {source.name!r}")
    if not _relation(conn, source.table):
        log.warning("match source %s skipped: %s does not exist", source.name, source.table)
        return None
    deleted = "AND NOT is_deleted" if _has_column(conn, source.table, "is_deleted") else ""
    flt = f"AND ({source.filter})" if source.filter else ""
    # The filter comes from the reviewed pipeline.yaml, not from user input.
    return sql.SQL(template.format(deleted=deleted, filter=flt))


def load_source_names(
    conn: psycopg.Connection, cfg: MatchConfig, std: Standardiser | None = None
) -> tuple[list[NameRecord], dict[str, int]]:
    """Every enabled source as name records, plus records per source (-1 = skipped)."""
    std = std or Standardiser.from_config(cfg.standardise)
    records: list[NameRecord] = []
    counts: dict[str, int] = {}
    for source in cfg.sources:
        query = source_query(conn, source)
        if query is None:
            counts[source.name] = -1
            continue
        with conn.cursor(row_factory=dict_row) as cur:
            rows = cur.execute(query).fetchall()
        built = build_records(rows, source.name, std)
        counts[source.name] = len(built)
        records.extend(built)
    return sorted(records), counts


_COLUMNS: Sequence[str] = (
    "source",
    "source_key",
    "variant_no",
    "name_raw",
    "name_std",
    "name_tokens",
    "block_key",
    "country",
    "region",
    "city",
    "website_domain",
    "lei",
    "fdic_cert",
    "registry_id",
    "_run_id",
)


def write_match_names(
    conn: psycopg.Connection, records: Sequence[NameRecord], run_id: int, sources: Iterable[str]
) -> int:
    """Replace the rows of the given sources in ``silver.match_name`` in one transaction."""
    refreshed = sorted(set(sources))
    with conn.transaction():
        conn.execute("DELETE FROM silver.match_name WHERE source = ANY(%s)", (refreshed,))
        with conn.cursor() as cur:
            copy_sql = sql.SQL("COPY silver.match_name ({}) FROM STDIN").format(
                sql.SQL(", ").join(sql.Identifier(c) for c in _COLUMNS)
            )
            with cur.copy(copy_sql) as copy:
                for r in records:
                    if r.source not in refreshed:
                        continue
                    copy.write_row(
                        (
                            r.source,
                            r.source_key,
                            r.variant_no,
                            r.name_raw,
                            r.name_std,
                            list(r.name_tokens),
                            r.block_key,
                            r.country,
                            r.region,
                            r.city,
                            r.website_domain,
                            r.lei,
                            r.fdic_cert,
                            r.registry_id,
                            run_id,
                        )
                    )
    return sum(1 for r in records if r.source in refreshed)
