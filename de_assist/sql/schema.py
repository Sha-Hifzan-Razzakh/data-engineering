"""The schema context model-written SQL is written against (SPEC 16.2).

For every table of ``sql.allow`` that exists and the read role may ``SELECT``: its columns and
types, a description per table and column, the PII flag of each column, the primary key, the
obvious join keys and an estimate of its rows (``pg_class.reltuples``). The model sees it as
compact text (:meth:`SchemaContext.text`); the validator uses the table names, the executor the
PII flags and the column lists.

Where the descriptions come from, first wins:

* ``e1.catalog.columns`` (the P1 silver and gold tables, described once for Unity Catalog and
  Postgres comments);
* the recipe registry for ``analytics.*`` marts (the recipe's description) and their standard
  columns;
* :data:`CTL_DESCRIPTIONS` for the ``ctl`` tables Assist reads;
* ``ctl.column_map`` for silver columns (source columns and transform);
* Postgres comments (``obj_description`` / ``col_description``).

PII: a column is PII when ``ctl.column_map.is_pii`` names it for that layer (the target column
of a silver table, the source columns of bronze, both for quarantine: ``de_core.inspect.pii``'s
rule) or when ``e1.catalog`` classifies it ``pii`` (``gold.dim_client.client_id``, ...).

The context is cached per process, keyed by the ``sql`` config and the database, for
``sql.schema_ttl_s`` seconds: building it reads the catalogs, which a question should not pay
for every time. Reading it needs the read connection inside ``read_only``.
"""

from __future__ import annotations

import hashlib
import json
import re
import threading
import time
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from fnmatch import fnmatchcase
from typing import Any

import psycopg

from de_assist.config import SYSTEM_SCHEMAS, SqlConfig

#: Standard columns of every ``analytics.*`` mart (SPEC 5.3).
MART_COLUMNS: Mapping[str, str] = {
    "recipe_run_id": "Recipe run that wrote the row (assist.recipe_run).",
    "analysed_at": "When the recipe ran, UTC.",
    "data_as_of": "When the data the recipe read was last written, UTC.",
    "business_as_of": "Latest business time the inputs cover, UTC.",
    "recipe_version": "Version of the recipe's computation.",
    "params_hash": "sha256 of the recipe params; one run per params hash is the latest.",
}

#: The ``ctl`` tables Assist may read, described for the model (the DDL has no comments).
CTL_DESCRIPTIONS: Mapping[str, tuple[str, Mapping[str, str]]] = {
    "ctl.pipeline": (
        "One row per pipeline config applied (P1 e1_p1_core_banking, P2 e1_p2_*, P5).",
        {
            "pipeline_id": "Pipeline id, e.g. e1_p1_core_banking.",
            "version": "Config version.",
            "enabled": "False when the pipeline is switched off.",
            "applied_at": "When this config was applied, UTC.",
        },
    ),
    "ctl.pipeline_entity": (
        "One row per entity (table) a pipeline loads, with its bronze, silver and quarantine "
        "tables.",
        {
            "entity": "Entity name, e.g. transaction.",
            "load_type": "full, watermark or cdc.",
            "quarantine_table": "Table holding rows that broke a rule.",
        },
    ),
    "ctl.run": (
        "One row per pipeline run: status, return code, times and row counts.",
        {
            "run_id": "Run id (primary key).",
            "status": "running, succeeded, failed or skipped.",
            "return_code": "0 ok, 1 ok with quarantine, 2 skipped (nothing new), 3 data breach, "
            "4 failure.",
            "started_at": "When the run started, UTC.",
            "ended_at": "When the run ended, UTC; null while running.",
            "rows_read": "Rows read from the source.",
            "rows_written": "Rows written to silver and gold.",
            "rows_quarantined": "Rows that broke a quarantine rule in this run.",
            "params": "Run parameters (jsonb): backfill window, rebuild layer, resume, ...",
        },
    ),
    "ctl.step_log": (
        "One row per step of a run (extract_bronze, rule:<id>, validate, silver_merge, "
        "gold:<stem>, ...).",
        {
            "step_no": "Order of the step in its run.",
            "step": "Step name.",
            "entity": "Entity the step worked on; null for run-wide steps.",
            "status": "running, succeeded, failed or skipped.",
            "rows": "Rows the step handled.",
            "message": "Error or note of the step.",
            "started_at": "When the step started, UTC.",
            "ended_at": "When the step ended, UTC.",
        },
    ),
    "ctl.watermark": (
        "Latest extracted watermark per pipeline entity (updated in place).",
        {
            "last_value": "Watermark value (source updated_at or id) as text.",
            "last_run_id": "Run that moved the watermark.",
            "updated_at": "When it moved, UTC.",
        },
    ),
    "ctl.reconciliation": (
        "Row counts (and amount totals) per run, entity and layer, compared with the source.",
        {
            "layer": "src, api, file, bronze, silver, quarantine, gold or sink.",
            "row_count": "Rows counted in that layer.",
            "amount_total": "Sum of the amount column, when the entity has one.",
            "matches_source": "True when the layer agrees with the source; null if not compared.",
            "checked_at": "When it was checked, UTC.",
        },
    ),
    "ctl.observation": (
        "Metrics observed per run and entity (volume, null rates, p50 of amounts) with their "
        "expected band.",
        {
            "metric": "Metric name, e.g. volume or p50:amount_czk.",
            "value": "Observed value.",
            "expected_low": "Lower end of the expected band.",
            "expected_high": "Upper end of the expected band.",
            "breached": "True when the value is outside the band.",
            "observed_at": "When it was observed, UTC.",
        },
    ),
    "ctl.match_metrics": (
        "P5 counterparty matching metrics per match run.",
        {
            "metric": "candidate_pairs, match_rate:<source>, precision, ...",
            "value": "Metric value.",
            "previous_value": "Same metric in the previous run.",
            "breached": "True when outside its band.",
            "created_at": "When it was recorded, UTC.",
        },
    ),
}

_FK = re.compile(r"FOREIGN KEY \(([^)]+)\) REFERENCES ([\w.\"]+)\(([^)]+)\)")


# --------------------------------------------------------------------------- the context
@dataclass(frozen=True)
class ColumnInfo:
    name: str
    type: str
    description: str | None = None
    pii: bool = False


@dataclass(frozen=True)
class TableInfo:
    name: str
    """``schema.table``."""
    kind: str
    """``table``, ``view``, ``matview``, ``partitioned`` or ``foreign``."""
    description: str | None
    columns: tuple[ColumnInfo, ...]
    primary_key: tuple[str, ...] = ()
    joins: tuple[str, ...] = ()
    """``column -> schema.table.column`` (foreign keys and the obvious ones)."""
    rows_estimate: int | None = None
    pii_keys: frozenset[str] = frozenset()
    """Every PII name known for the table, columns or not: keys inside JSON values (an
    API-layout quarantine payload) are masked by these."""

    @property
    def schema(self) -> str:
        return self.name.split(".", 1)[0]

    @property
    def column_names(self) -> tuple[str, ...]:
        return tuple(c.name for c in self.columns)

    @property
    def pii_columns(self) -> frozenset[str]:
        return frozenset(c.name for c in self.columns if c.pii)

    def as_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "kind": self.kind,
            "description": self.description,
            "rows_estimate": self.rows_estimate,
            "primary_key": list(self.primary_key),
            "joins": list(self.joins),
            "columns": [
                {"name": c.name, "type": c.type, "description": c.description, "pii": c.pii}
                for c in self.columns
            ],
        }


@dataclass(frozen=True)
class SchemaContext:
    """What model-written SQL may read, as the model sees it."""

    tables: tuple[TableInfo, ...]
    allow: tuple[str, ...]
    built_at: datetime
    _by_name: dict[str, TableInfo] = field(default_factory=dict, compare=False, repr=False)

    def __post_init__(self) -> None:
        self._by_name.update({t.name: t for t in self.tables})

    @property
    def names(self) -> frozenset[str]:
        return frozenset(self._by_name)

    def table(self, name: str) -> TableInfo | None:
        return self._by_name.get(name)

    def pii(self, name: str) -> frozenset[str]:
        t = self._by_name.get(name)
        return t.pii_columns if t is not None else frozenset()

    def pii_keys(self, name: str) -> frozenset[str]:
        t = self._by_name.get(name)
        return (t.pii_keys | t.pii_columns) if t is not None else frozenset()

    def sqlglot_schema(self, names: Iterable[str]) -> dict[str, dict[str, dict[str, str]]]:
        """``{schema: {table: {column: type}}}`` for sqlglot's qualify / lineage. Types are
        all ``TEXT``: lineage needs the names, and Postgres type strings do not all parse."""
        out: dict[str, dict[str, dict[str, str]]] = {}
        for name in names:
            t = self._by_name.get(name)
            if t is not None:
                schema, table = t.name.split(".", 1)
                out.setdefault(schema, {})[table] = {c.name: "TEXT" for c in t.columns}
        return out

    def text(self) -> str:
        """Compact text for the prompt: per table a head line (name, kind, row estimate,
        description), its key and joins, then one line per column (the standard columns of
        the analytics marts once, at the top). Deterministic."""
        blocks: list[str] = []
        if any(t.schema == "analytics" for t in self.tables):
            blocks.append(
                "Every analytics.* mart starts with the standard columns "
                + "; ".join(f"{k}: {v.rstrip('.')}" for k, v in MART_COLUMNS.items())
                + ". The latest result of a recipe is the rows of its largest recipe_run_id."
            )
        for t in self.tables:
            rows = "rows unknown" if t.rows_estimate is None else f"~{t.rows_estimate:,} rows"
            kind = "" if t.kind == "table" else f"{t.kind}, "
            head = f"{t.name} ({kind}{rows})"
            if t.description:
                head += f" -- {_one_line(t.description)}"
            lines = [head]
            if t.primary_key:
                lines.append("  key: " + ", ".join(t.primary_key))
            if t.joins:
                lines.append("  joins: " + "; ".join(t.joins))
            mart = t.schema == "analytics"
            if mart:
                lines.append("  " + ", ".join(c.name for c in t.columns if c.name in MART_COLUMNS))
            for c in t.columns:
                if mart and c.name in MART_COLUMNS:
                    continue
                line = f"  {c.name} {short_type(c.type)}" + (" PII" if c.pii else "")
                if c.description:
                    line += f" -- {_one_line(c.description)}"
                lines.append(line)
            blocks.append("\n".join(lines))
        return "\n\n".join(blocks) or "(no readable tables)"

    @property
    def sha256(self) -> str:
        return hashlib.sha256(self.text().encode("utf-8")).hexdigest()

    def as_dict(self) -> dict[str, Any]:
        return {
            "allow": list(self.allow),
            "built_at": self.built_at.isoformat(),
            "sha256": self.sha256,
            "tables": [t.as_dict() for t in self.tables],
            "text": self.text(),
        }


def _one_line(text: str) -> str:
    return " ".join(text.split())


_TYPES = (
    ("timestamp with time zone", "timestamptz"),
    ("timestamp without time zone", "timestamp"),
    ("character varying", "varchar"),
    ("character", "char"),
    ("double precision", "float8"),
)


def short_type(typ: str) -> str:
    """``timestamp with time zone`` -> ``timestamptz``: the same type, fewer prompt tokens."""
    for long, short in _TYPES:
        if typ.startswith(long):
            return short + typ[len(long) :]
    return typ


# --------------------------------------------------------------------------- allow-list
def allowed(name: str, allow: Sequence[str]) -> bool:
    """Whether ``schema.table`` is in the allow-list (``schema.*`` or the exact name). System
    catalogs never are, whatever the list says."""
    schema = name.split(".", 1)[0]
    if schema in SYSTEM_SCHEMAS or schema.startswith("pg_"):
        return False
    return any(
        fnmatchcase(name, entry) if entry.endswith(".*") else name == entry for entry in allow
    )


# --------------------------------------------------------------------------- building
_KINDS = {"r": "table", "v": "view", "m": "matview", "p": "partitioned", "f": "foreign"}

_RELATIONS_SQL = """
SELECT n.nspname, c.relname, c.relkind::text, c.reltuples::float8,
       obj_description(c.oid, 'pg_class')
FROM pg_catalog.pg_class AS c
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
WHERE n.nspname = ANY(%(schemas)s)
  AND c.relkind IN ('r', 'v', 'm', 'p', 'f')
  AND NOT c.relispartition
  AND has_table_privilege(c.oid, 'SELECT')
ORDER BY n.nspname, c.relname"""

_COLUMNS_SQL = """
SELECT n.nspname, c.relname, a.attname, format_type(a.atttypid, a.atttypmod),
       col_description(c.oid, a.attnum)
FROM pg_catalog.pg_attribute AS a
JOIN pg_catalog.pg_class AS c ON c.oid = a.attrelid
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
WHERE n.nspname = ANY(%(schemas)s) AND a.attnum > 0 AND NOT a.attisdropped
  AND c.relkind IN ('r', 'v', 'm', 'p', 'f') AND NOT c.relispartition
ORDER BY n.nspname, c.relname, a.attnum"""

_KEYS_SQL = """
SELECT n.nspname, c.relname,
       array_agg(a.attname::text ORDER BY k.ord) AS cols
FROM pg_catalog.pg_index AS i
JOIN pg_catalog.pg_class AS c ON c.oid = i.indrelid
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
CROSS JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord)
JOIN pg_catalog.pg_attribute AS a ON a.attrelid = c.oid AND a.attnum = k.attnum
WHERE i.indisprimary AND n.nspname = ANY(%(schemas)s)
GROUP BY n.nspname, c.relname"""

_FKS_SQL = """
SELECT n.nspname, c.relname, pg_get_constraintdef(con.oid)
FROM pg_catalog.pg_constraint AS con
JOIN pg_catalog.pg_class AS c ON c.oid = con.conrelid
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
WHERE con.contype = 'f' AND n.nspname = ANY(%(schemas)s)
ORDER BY n.nspname, c.relname, con.conname"""

_COLUMN_MAP_SQL = """
SELECT e.bronze, e.silver, e.quarantine_table, m.source_columns, m.target_column, m.transform,
       m.is_pii
FROM ctl.column_map AS m
JOIN ctl.pipeline_entity AS e USING (pipeline_id, entity)
ORDER BY e.pipeline_id, e.entity, m.ordinal"""


def _catalog_descriptions() -> dict[str, tuple[str | None, dict[str, str], set[str]]]:
    """``e1.catalog``, the recipe marts and the ctl texts: table -> (description, columns, PII)."""
    out: dict[str, tuple[str | None, dict[str, str], set[str]]] = {}
    try:
        from e1.catalog.columns import TABLES
    except ImportError:  # the e1 package is not installed: Postgres comments only
        TABLES = ()
    for t in TABLES:
        out[t.fqn] = (
            f"{t.description} Grain: {t.grain}.",
            {c.name: c.description for c in t.columns},
            {c.name for c in t.columns if c.classification == "pii"},
        )
    try:
        from de_assist.analytics.recipe import registry

        for r in registry().values():
            spec = r.spec
            key = ", ".join(spec.key)
            out[spec.mart] = (
                f"Mart of recipe {spec.name}: {spec.description} One run's rows per "
                f"recipe_run_id; key ({key}) within a run.",
                dict(MART_COLUMNS),
                set(),
            )
    except Exception:  # a recipe module that fails to import must not hide the schema
        pass
    for name, (text, columns) in CTL_DESCRIPTIONS.items():
        out[name] = (text, dict(columns), set())
    return out


def _column_map(
    conn: psycopg.Connection[Any],
) -> tuple[dict[str, set[str]], dict[str, dict[str, str]]]:
    """PII columns per table from ``ctl.column_map``, and descriptions of silver columns."""
    pii: dict[str, set[str]] = {}
    described: dict[str, dict[str, str]] = {}
    row = conn.execute(
        "SELECT coalesce(has_table_privilege(to_regclass('ctl.column_map'), 'SELECT'), false)"
        " AND coalesce(has_table_privilege(to_regclass('ctl.pipeline_entity'), 'SELECT'), false)"
    ).fetchone()
    if not (row and row[0]):
        return pii, described
    for bronze, silver, quarantine, sources, target, transform, is_pii in conn.execute(
        _COLUMN_MAP_SQL
    ).fetchall():
        sources = list(sources or [])
        if silver:
            text = "From " + ", ".join(sources) + (f" ({transform})" if transform else "") + "."
            described.setdefault(silver, {}).setdefault(target, text)
        if not is_pii:
            continue
        if silver:
            pii.setdefault(silver, set()).add(target)
        if bronze:
            pii.setdefault(bronze, set()).update(sources)
        if quarantine:
            pii.setdefault(quarantine, set()).update([*sources, target])
    return pii, described


def build_schema(
    conn: psycopg.Connection[Any], config: SqlConfig, *, now: datetime | None = None
) -> SchemaContext:
    """Read the context from the database (inside ``read_only``)."""
    schemas = sorted({a.split(".", 1)[0] for a in config.allow})
    params = {"schemas": schemas}
    relations = [
        r
        for r in conn.execute(_RELATIONS_SQL, params).fetchall()
        if allowed(f"{r[0]}.{r[1]}", config.allow)
    ]
    names = {f"{r[0]}.{r[1]}" for r in relations}
    columns: dict[str, list[tuple[str, str, str | None]]] = {}
    for schema, table, col, typ, comment in conn.execute(_COLUMNS_SQL, params).fetchall():
        name = f"{schema}.{table}"
        if name in names:
            columns.setdefault(name, []).append((str(col), str(typ), comment))
    keys = {
        f"{s}.{t}": tuple(str(c) for c in cols)
        for s, t, cols in conn.execute(_KEYS_SQL, params).fetchall()
    }
    fks: dict[str, list[str]] = {}
    for schema, table, definition in conn.execute(_FKS_SQL, params).fetchall():
        m = _FK.search(str(definition))
        if m:
            own = [c.strip().strip('"') for c in m.group(1).split(",")]
            ref = m.group(2).replace('"', "")
            ref_cols = [c.strip().strip('"') for c in m.group(3).split(",")]
            fks.setdefault(f"{schema}.{table}", []).extend(
                f"{c} -> {ref}.{rc}" for c, rc in zip(own, ref_cols, strict=False)
            )
    map_pii, map_text = _column_map(conn)
    catalog = _catalog_descriptions()
    single_keys = {cols[0]: name for name, cols in keys.items() if len(cols) == 1}
    tables: list[TableInfo] = []
    for schema, table, relkind, reltuples, comment in relations:
        name = f"{schema}.{table}"
        described, col_text, cat_pii = catalog.get(name, (None, {}, set()))
        pii = cat_pii | map_pii.get(name, set())
        cols = tuple(
            ColumnInfo(
                name=col,
                type=typ,
                description=col_text.get(col) or map_text.get(name, {}).get(col) or note,
                pii=col in pii,
            )
            for col, typ, note in columns.get(name, [])
        )
        tables.append(
            TableInfo(
                name=name,
                kind=_KINDS.get(str(relkind), "table"),
                description=described or comment,
                columns=cols,
                primary_key=keys.get(name, ()),
                joins=tuple(_joins(name, cols, fks.get(name, []), single_keys, names)),
                rows_estimate=None if reltuples is None or reltuples < 0 else int(reltuples),
                pii_keys=frozenset(pii),
            )
        )
    return SchemaContext(
        tables=tuple(tables),
        allow=tuple(config.allow),
        built_at=now or datetime.now(UTC),
    )


def _joins(
    name: str,
    cols: Sequence[ColumnInfo],
    fks: Sequence[str],
    single_keys: Mapping[str, str],
    names: set[str],
) -> list[str]:
    """Foreign keys, then the obvious joins: a ``_run_id`` / ``run_id`` to ``ctl.run``, a
    ``pipeline_id`` to ``ctl.pipeline``, a ``*_sk`` to the table whose key it is."""
    out = list(dict.fromkeys(fks))
    have = {j.split(" -> ", 1)[0] for j in out}
    for c in cols:
        if c.name in have:
            continue
        target: str | None = None
        if c.name in ("_run_id", "run_id", "last_run_id") and name != "ctl.run":
            target = "ctl.run.run_id" if "ctl.run" in names else None
        elif c.name == "pipeline_id" and name != "ctl.pipeline":
            target = "ctl.pipeline.pipeline_id" if "ctl.pipeline" in names else None
        elif c.name.endswith("_sk") and single_keys.get(c.name) not in (None, name):
            owner = single_keys[c.name]
            target = f"{owner}.{c.name}" if owner in names else None
        if target:
            out.append(f"{c.name} -> {target}")
    return out


# --------------------------------------------------------------------------- cache
_CACHE: dict[tuple[str, str], tuple[float, SchemaContext]] = {}
_LOCK = threading.Lock()


def _key(conn: psycopg.Connection[Any], config: SqlConfig) -> tuple[str, str]:
    cfg = json.dumps(
        {"allow": config.allow, "deny": config.deny_functions}, sort_keys=True, default=str
    )
    info = conn.info
    where = f"{info.host}:{info.port}/{info.dbname}?user={info.user}"
    return hashlib.sha256(cfg.encode()).hexdigest(), where


def schema_context(
    conn: psycopg.Connection[Any], config: SqlConfig, *, refresh: bool = False
) -> SchemaContext:
    """The cached context for this database and config, built when missing or older than
    ``config.schema_ttl_s`` (or with ``refresh``). Call inside ``read_only``."""
    key = _key(conn, config)
    now = time.monotonic()
    with _LOCK:
        hit = _CACHE.get(key)
    if hit is not None and not refresh and now - hit[0] < config.schema_ttl_s:
        return hit[1]
    ctx = build_schema(conn, config)
    with _LOCK:
        _CACHE[key] = (now, ctx)
    return ctx


def clear_cache() -> None:
    """Forget every cached context (tests; after a migration in a long-lived process)."""
    with _LOCK:
        _CACHE.clear()


__all__ = [
    "CTL_DESCRIPTIONS",
    "ColumnInfo",
    "SchemaContext",
    "TableInfo",
    "allowed",
    "build_schema",
    "clear_cache",
    "schema_context",
]
