"""Typed models for ``pipeline.yaml`` version 2.

The engine reads everything it does from these models: which tables to discover, which columns
to take and how to map, cast and transform each one, how to filter at the source, how to merge,
where failing rows go and what to watch. No table or column name appears in engine code.
"""

from __future__ import annotations

import re
from datetime import timedelta
from typing import Annotated, Literal

from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, field_validator, model_validator

_IDENT = re.compile(r"^[a-z_][a-z0-9_]*$")
_QUALIFIED = re.compile(r"^[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*$")
_CALL = re.compile(r"^[a-z_][a-z0-9_]*(\(.*\))?$")
_SQL_TYPE = re.compile(r"^[a-z][a-z0-9_ ]*(\(\s*\d+\s*(,\s*\d+\s*)?\))?(\[\])?$")
_DURATION = re.compile(r"^(\d+)\s*([smhd])$")
_UNITS = {"s": "seconds", "m": "minutes", "h": "hours", "d": "days"}


def parse_duration(value: object) -> object:
    """Accept ``30s``, ``5m``, ``1h``, ``2d`` (or anything pydantic already understands)."""
    if isinstance(value, str):
        match = _DURATION.match(value.strip())
        if match:
            return timedelta(**{_UNITS[match.group(2)]: int(match.group(1))})
    return value


Duration = Annotated[timedelta, BeforeValidator(parse_duration)]


def _check_ident(value: str, what: str) -> str:
    if not _IDENT.match(value):
        raise ValueError(f"{what} {value!r} must be lower_snake_case")
    return value


def _check_qualified(value: str) -> str:
    if not _QUALIFIED.match(value):
        raise ValueError(f"{value!r} must be schema.table in lower_snake_case")
    return value


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, populate_by_name=True)


class PipelineMeta(_Model):
    id: str
    owner: str
    description: str | None = None
    tags: list[str] = Field(default_factory=list)

    @field_validator("id")
    @classmethod
    def _id(cls, value: str) -> str:
        return _check_ident(value, "pipeline id")


class Discovery(_Model):
    include_tables: list[str] = Field(default_factory=lambda: ["*"])
    exclude_tables: list[str] = Field(default_factory=list)
    exclude_columns_matching: list[str] = Field(default_factory=list)

    @field_validator("exclude_columns_matching")
    @classmethod
    def _regex_compiles(cls, patterns: list[str]) -> list[str]:
        for pattern in patterns:
            re.compile(pattern)
        return patterns


class Extraction(_Model):
    isolation: Literal["read_committed", "repeatable_read", "serializable"] = "repeatable_read"
    page_by: list[str] = Field(default_factory=lambda: ["updated_at", "pk"])
    page_size: int = Field(default=50_000, gt=0)


ParamValue = str | int | float | bool


class HttpAuth(_Model):
    """How requests authenticate. Secrets come in through ``${ENV}`` substitution."""

    kind: Literal["none", "api_key", "bearer", "oauth_client_credentials"] = "none"
    name: str = "X-Api-Key"
    location: Literal["header", "query"] = "header"
    value: str | None = None
    token: str | None = None
    token_url: str | None = None
    client_id: str | None = None
    client_secret: str | None = None
    scope: str | None = None

    @model_validator(mode="after")
    def _required(self) -> HttpAuth:
        needed = {
            "api_key": ["value"],
            "bearer": ["token"],
            "oauth_client_credentials": ["token_url", "client_id", "client_secret"],
        }.get(self.kind, [])
        missing = [f for f in needed if getattr(self, f) is None]
        if missing:
            raise ValueError(f"auth kind {self.kind!r} needs {', '.join(missing)}")
        return self


class HttpPagination(_Model):
    """Which paginator reads the endpoint and with which parameter names."""

    strategy: Literal["offset", "page_number", "cursor", "none"] = "none"
    page_size: int = Field(default=100, gt=0)
    offset_param: str = "offset"
    limit_param: str = "limit"
    page_param: str = "page"
    size_param: str = "per_page"
    start: int = 1
    next_path: str | None = None
    cursor_param: str | None = None

    @model_validator(mode="after")
    def _cursor(self) -> HttpPagination:
        if self.strategy == "cursor" and not self.next_path:
            raise ValueError("cursor pagination needs next_path")
        return self


class HttpDateSlicing(_Model):
    """Read a date range in windows. ``rolling_days`` re-reads the days before the interval end."""

    from_param: str
    to_param: str
    step: Duration = timedelta(days=1)
    overlap: Duration = timedelta(0)
    fmt: str = "%Y-%m-%d"
    rolling_days: int | None = Field(default=None, gt=0)


class HttpRateLimit(_Model):
    per_second: float = Field(gt=0)
    burst: int = Field(default=1, ge=1)


class HttpEndpoint(_Model):
    """Endpoint settings. ``source.http`` gives defaults; each entity's ``http`` overrides them.

    ``field_map`` renames source fields to the canonical names the columns read
    (``canonical: json.path``); dotted paths flatten nested objects. Unmapped fields are kept,
    so bronze never loses a field.
    """

    base_url: str | None = None
    endpoint: str | None = None
    params: dict[str, ParamValue] = Field(default_factory=dict)
    headers: dict[str, str] = Field(default_factory=dict)
    response_format: Literal["json", "csv"] | None = None
    records_path: str | None = None
    record_path: str | None = None
    total_path: str | None = None
    auth: HttpAuth | None = None
    pagination: HttpPagination | None = None
    date_slicing: HttpDateSlicing | None = None
    rate_limit: HttpRateLimit | None = None
    concurrency: int | None = Field(default=None, ge=1)
    timeout: float | None = Field(default=None, gt=0)
    dedup_keys: list[str] = Field(default_factory=list)
    field_map: dict[str, str] = Field(default_factory=dict)

    def merged(self, override: HttpEndpoint | None) -> HttpEndpoint:
        """These settings with every field ``override`` sets replacing them (params merge)."""
        if override is None:
            return self
        data = self.model_dump(exclude_unset=True)
        data.update(override.model_dump(exclude_unset=True))
        data["params"] = {**self.params, **override.params}
        data["headers"] = {**self.headers, **override.headers}
        return HttpEndpoint.model_validate(data)


class BulkFile(_Model):
    """A full extract published as a file (CSV, optionally inside a ZIP) for first loads.

    ``url`` is downloaded (streamed to a temporary file); ``path`` reads a local file instead.
    Headers are normalised to snake_case, then ``field_map`` renames them like the API's.
    """

    url: str | None = None
    path: str | None = None
    member: str | None = None
    encoding: str = "utf-8"
    delimiter: str = ","
    field_map: dict[str, str] = Field(default_factory=dict)

    def merged(self, override: BulkFile | None) -> BulkFile:
        if override is None:
            return self
        data = self.model_dump(exclude_unset=True)
        data.update(override.model_dump(exclude_unset=True))
        data["field_map"] = {**self.field_map, **override.field_map}
        return BulkFile.model_validate(data)


class Source(_Model):
    type: Literal["postgres", "http_json", "file"]
    connection: str | None = None
    schema_name: str | None = Field(default=None, alias="schema")
    discovery: Discovery = Field(default_factory=Discovery)
    extraction: Extraction = Field(default_factory=Extraction)
    http: HttpEndpoint | None = None
    bulk: BulkFile | None = None

    @field_validator("schema_name")
    @classmethod
    def _schema(cls, value: str | None) -> str | None:
        return None if value is None else _check_ident(value, "source schema")

    @model_validator(mode="after")
    def _by_type(self) -> Source:
        if self.type == "postgres":
            missing = [
                n
                for n, v in (("connection", self.connection), ("schema", self.schema_name))
                if v is None
            ]
            if missing:
                raise ValueError(f"a postgres source needs {', '.join(missing)}")
        if self.type == "http_json" and (self.http is None or not self.http.base_url):
            raise ValueError("an http_json source needs http.base_url")
        return self

    @property
    def pg_connection(self) -> str:
        """The connection string of a postgres source (validated as present for that type)."""
        if self.connection is None:
            raise ValueError(f"source type {self.type!r} has no connection")
        return self.connection

    @property
    def pg_schema(self) -> str:
        """The schema of a postgres source (validated as present for that type)."""
        if self.schema_name is None:
            raise ValueError(f"source type {self.type!r} has no schema")
        return self.schema_name


class Watermark(_Model):
    column: str
    overlap: Duration = timedelta(0)

    @field_validator("column")
    @classmethod
    def _col(cls, value: str) -> str:
        return _check_ident(value, "watermark column")


class MergeSettings(_Model):
    newer_wins_column: str = "_src_updated_at"
    delete_mode: Literal["soft", "hard", "none"] = "soft"


class QuarantineSettings(_Model):
    threshold: float = Field(default=0.01, ge=0, le=1)
    on_breach: Literal["return_code_3", "fail", "warn"] = "return_code_3"


class SchemaDriftPolicy(_Model):
    new_nullable_column: Literal["add_and_warn", "warn", "fail", "ignore"] = "add_and_warn"
    dropped_or_retyped: Literal["fail", "warn"] = "fail"


class Observability(_Model):
    freshness_max: Duration | None = None
    volume_band: float | None = Field(default=None, gt=0)
    null_rate: Literal["key_columns", "all", "none"] | list[str] = "key_columns"
    distribution: list[str] = Field(default_factory=list)


LoadType = Literal["full", "watermark", "cdc"]
OnMissing = Literal["quarantine", "inferred_member", "null"]


class Defaults(_Model):
    load_type: LoadType = "watermark"
    watermark: Watermark | None = None
    hash_columns: Literal["business"] | list[str] = "business"
    merge: MergeSettings = Field(default_factory=MergeSettings)
    quarantine: QuarantineSettings = Field(default_factory=QuarantineSettings)
    schema_drift: SchemaDriftPolicy = Field(default_factory=SchemaDriftPolicy)
    observability: Observability = Field(default_factory=Observability)


class ColumnSpec(_Model):
    """One target column: where it comes from and how it is produced."""

    source: str | list[str]
    target: str
    type: str | None = None
    nullable: bool = True
    transform: str | None = None
    default: str | None = None
    rules: list[str] = Field(default_factory=list)
    references: str | None = None
    on_missing: OnMissing | None = None
    pii: bool = False

    @field_validator("target")
    @classmethod
    def _target(cls, value: str) -> str:
        return _check_ident(value, "target column")

    @field_validator("type")
    @classmethod
    def _sql_type(cls, value: str | None) -> str | None:
        if value is not None and not _SQL_TYPE.match(value):
            raise ValueError(f"type {value!r} is not a plain SQL type such as numeric(12,2)")
        return value

    @field_validator("source")
    @classmethod
    def _sources(cls, value: str | list[str]) -> str | list[str]:
        names = [value] if isinstance(value, str) else value
        if not names:
            raise ValueError("source needs at least one column")
        for name in names:
            _check_ident(name, "source column")
        return value

    @field_validator("transform", "rules")
    @classmethod
    def _calls(cls, value: str | list[str] | None) -> str | list[str] | None:
        for call in [value] if isinstance(value, str) else (value or []):
            if not _CALL.match(call):
                raise ValueError(f"{call!r} must look like name or name(args)")
        return value

    @field_validator("references")
    @classmethod
    def _reference(cls, value: str | None) -> str | None:
        if value is not None and not re.match(r"^[a-z_][a-z0-9_]*(\.[a-z_][a-z0-9_]*){2}$", value):
            raise ValueError(f"references {value!r} must be schema.table.column")
        return value

    @model_validator(mode="after")
    def _on_missing_needs_reference(self) -> ColumnSpec:
        if self.on_missing is not None and self.references is None:
            raise ValueError("on_missing needs references")
        return self

    @property
    def source_columns(self) -> list[str]:
        return [self.source] if isinstance(self.source, str) else list(self.source)


class EntityCheck(_Model):
    """A row-level check over the typed staging row; failing rows are quarantined.

    ``expression`` is SQL that is true for a passing row. It may use ``{interval_start}`` and
    ``{interval_end}``, bound as parameters at run time.
    """

    id: str
    expression: str
    reason: str
    action: Literal["quarantine", "warn"] = "quarantine"

    @field_validator("id")
    @classmethod
    def _id(cls, value: str) -> str:
        if not re.match(r"^[A-Za-z][A-Za-z0-9_]*$", value):
            raise ValueError(f"check id {value!r} must be letters, digits and underscores")
        return value


class Route(_Model):
    quarantine: str | None = None

    @field_validator("quarantine")
    @classmethod
    def _qualified(cls, value: str | None) -> str | None:
        return None if value is None else _check_qualified(value)


class Entity(_Model):
    name: str
    source_table: str
    bronze: str
    silver: str | None = None
    primary_key: list[str] = Field(min_length=1)
    load_type: LoadType | None = None
    watermark: Watermark | None = None
    source_filter: str | None = None
    dedup_order: list[str] = Field(default_factory=list)
    columns: list[ColumnSpec] = Field(min_length=1)
    passthrough: bool = True
    quality_profile: str | None = None
    route: Route = Field(default_factory=Route)
    enabled: bool = True
    http: HttpEndpoint | None = None
    bulk: BulkFile | None = None
    checks: list[EntityCheck] = Field(default_factory=list)

    @field_validator("name")
    @classmethod
    def _name(cls, value: str) -> str:
        return _check_ident(value, "entity name")

    @field_validator("source_table")
    @classmethod
    def _table(cls, value: str) -> str:
        return _check_ident(value, "source table")

    @field_validator("bronze")
    @classmethod
    def _bronze(cls, value: str) -> str:
        return _check_qualified(value)

    @field_validator("silver")
    @classmethod
    def _silver(cls, value: str | None) -> str | None:
        return None if value is None else _check_qualified(value)

    @field_validator("primary_key")
    @classmethod
    def _pk(cls, value: list[str]) -> list[str]:
        for column in value:
            _check_ident(column, "primary key column")
        return value

    @model_validator(mode="after")
    def _columns_consistent(self) -> Entity:
        targets = [c.target for c in self.columns]
        dupes = sorted({t for t in targets if targets.count(t) > 1})
        if dupes:
            raise ValueError(f"duplicate target columns: {', '.join(dupes)}")
        missing = [k for k in self.primary_key if k not in targets]
        if missing:
            raise ValueError(f"primary key columns not mapped: {', '.join(missing)}")
        return self


class Partition(_Model):
    by: str
    interval: Literal["day", "month", "year"]


GoldKind = Literal[
    "dimension",
    "transaction_fact",
    "periodic_snapshot",
    "accumulating_snapshot",
    "aggregate",
    "reference",
]


class GoldTable(_Model):
    table: str
    kind: GoldKind | None = None
    build: str | None = None
    ddl: str | None = None
    scd: Literal[1, 2] | None = None
    natural_key: list[str] = Field(default_factory=list)
    grain: list[str] = Field(default_factory=list)
    unknown_member: bool = False
    inferred_members: bool = False
    partition: Partition | None = None
    depends_on: list[str] = Field(default_factory=list)

    @field_validator("table")
    @classmethod
    def _table(cls, value: str) -> str:
        return _check_qualified(value)

    @model_validator(mode="after")
    def _dimension_rules(self) -> GoldTable:
        if self.kind == "dimension" and not self.natural_key:
            raise ValueError("a dimension needs natural_key")
        if self.scd is not None and self.kind != "dimension":
            raise ValueError("scd applies only to dimensions")
        return self


class Alerts(_Model):
    on_failure: list[str] = Field(default_factory=lambda: ["log"])
    on_quality_breach: list[str] = Field(default_factory=lambda: ["log"])


class ResolvedEntity(_Model):
    """An entity with pipeline defaults applied: what the engine actually runs."""

    pipeline_id: str
    entity: Entity
    load_type: LoadType
    watermark: Watermark | None
    hash_columns: list[str]
    merge: MergeSettings
    quarantine: QuarantineSettings
    schema_drift: SchemaDriftPolicy
    observability: Observability
    quarantine_table: str | None
    http: HttpEndpoint | None = None
    bulk: BulkFile | None = None

    @property
    def name(self) -> str:
        return self.entity.name

    @property
    def target_columns(self) -> list[str]:
        return [c.target for c in self.entity.columns]

    @property
    def business_columns(self) -> list[str]:
        """Target columns that are not part of the primary key."""
        return [c for c in self.target_columns if c not in self.entity.primary_key]


class PipelineConfig(_Model):
    version: Literal[2]
    pipeline: PipelineMeta
    source: Source
    defaults: Defaults = Field(default_factory=Defaults)
    entities: list[Entity] = Field(min_length=1)
    gold: list[GoldTable] = Field(default_factory=list)
    contract: str | None = None
    quality: str | None = None
    alerts: Alerts = Field(default_factory=Alerts)

    @model_validator(mode="after")
    def _entities_unique(self) -> PipelineConfig:
        names = [e.name for e in self.entities]
        dupes = sorted({n for n in names if names.count(n) > 1})
        if dupes:
            raise ValueError(f"duplicate entity names: {', '.join(dupes)}")
        for entity in self.entities:
            self.resolve(entity)  # surfaces missing watermarks at load time
        return self

    def resolve(self, entity: Entity) -> ResolvedEntity:
        """Apply pipeline defaults to one entity."""
        d = self.defaults
        load_type = entity.load_type or d.load_type
        watermark = entity.watermark or d.watermark
        if load_type == "watermark" and watermark is None:
            raise ValueError(f"entity {entity.name!r} loads by watermark but has none")
        if load_type != "watermark":
            watermark = None
        hash_columns = (
            [c.target for c in entity.columns if c.target not in entity.primary_key]
            if d.hash_columns == "business"
            else list(d.hash_columns)
        )
        quarantine_table = entity.route.quarantine
        if quarantine_table is None and entity.silver is not None:
            quarantine_table = "quarantine." + entity.silver.split(".", 1)[1]
        return ResolvedEntity(
            pipeline_id=self.pipeline.id,
            entity=entity,
            load_type=load_type,
            watermark=watermark,
            hash_columns=hash_columns,
            merge=d.merge,
            quarantine=d.quarantine,
            schema_drift=d.schema_drift,
            observability=d.observability,
            quarantine_table=quarantine_table,
            http=(self.source.http.merged(entity.http) if self.source.http else entity.http),
            bulk=(self.source.bulk.merged(entity.bulk) if self.source.bulk else entity.bulk),
        )

    def resolved_entities(self) -> list[ResolvedEntity]:
        return [self.resolve(e) for e in self.entities]

    def entity(self, name: str) -> ResolvedEntity:
        for e in self.entities:
            if e.name == name:
                return self.resolve(e)
        raise KeyError(name)
