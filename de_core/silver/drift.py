"""Schema drift: the live source against the source contract, checked before anything loads.

``contract.yaml`` (next to ``pipeline.yaml``) lists every source table and column with the type
P1 expects. Per the pipeline's ``schema_drift`` policy:

* a **new** column (in the source, not in the contract) -> ``new_nullable_column``:
  ``add_and_warn`` adds it to the bronze table and warns (it is not loaded until mapped),
  ``warn`` only warns, ``fail`` stops, ``ignore`` does nothing;
* a **dropped** mapped column or a **retyped** contract column -> ``dropped_or_retyped``:
  ``fail`` raises :class:`SchemaDriftError` (return code 4) before any load, ``warn`` warns.

A dropped column the mapping doesn't read is only a warning: nothing P1 loads depends on it.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import psycopg
import yaml
from psycopg import sql
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from de_core.config import LoadedConfig, ResolvedEntity
from de_core.errors import ConfigError, SchemaDriftError
from de_core.metadata import compare_schema, read_columns
from de_core.sqlgen import qualified

log = logging.getLogger(__name__)


class ContractColumn(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    type: str
    nullable: bool = True


class SourceContract(BaseModel):
    """``contract.yaml``: expected source tables, columns and types."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    version: int = 1
    source_schema: str
    tables: dict[str, dict[str, ContractColumn]] = Field(default_factory=dict)

    def types(self, table: str) -> dict[str, str]:
        return {c: spec.type for c, spec in self.tables.get(table, {}).items()}


def contract_path(loaded: LoadedConfig) -> Path | None:
    rel = loaded.config.contract
    if rel is None:
        return None
    path = Path(rel)
    if not path.is_absolute() and loaded.path is not None:
        path = loaded.path.parent / path
    return path


def load_contract(path: Path) -> SourceContract:
    try:
        data: Any = yaml.safe_load(path.read_text(encoding="utf-8"))
        return SourceContract.model_validate(data)
    except (OSError, yaml.YAMLError, ValidationError) as exc:
        raise ConfigError(f"cannot read source contract {path}: {exc}") from exc


@dataclass
class DriftReport:
    """What changed in one source table."""

    entity: str
    table: str
    new: list[str] = field(default_factory=list)
    added_to_bronze: list[str] = field(default_factory=list)
    dropped_mapped: list[str] = field(default_factory=list)
    dropped_unmapped: list[str] = field(default_factory=list)
    retyped: dict[str, tuple[str, str]] = field(default_factory=dict)

    @property
    def breaking(self) -> bool:
        # any column the contract lists, mapped or not, counts: bronze keeps every source column
        return bool(self.dropped_mapped or self.dropped_unmapped or self.retyped)

    @property
    def clean(self) -> bool:
        return not (self.new or self.dropped_mapped or self.dropped_unmapped or self.retyped)

    def describe(self) -> str:
        parts = []
        if self.dropped_mapped:
            parts.append(f"dropped {', '.join(self.dropped_mapped)}")
        if self.retyped:
            parts.append(
                "retyped "
                + ", ".join(f"{c} {exp} -> {act}" for c, (exp, act) in self.retyped.items())
            )
        if self.new:
            parts.append(f"new {', '.join(self.new)}")
        if self.dropped_unmapped:
            parts.append(f"dropped (unmapped) {', '.join(self.dropped_unmapped)}")
        return f"{self.table}: " + ("; ".join(parts) or "no change")


def _bronze_add(conn: psycopg.Connection[Any], bronze: str, name: str, type_: str) -> None:
    conn.execute(
        sql.SQL("ALTER TABLE {} ADD COLUMN IF NOT EXISTS {} {}").format(
            qualified(bronze), sql.Identifier(name), sql.SQL(type_)
        )
    )


def _exists(conn: psycopg.Connection[Any], table: str) -> bool:
    row = conn.execute("SELECT to_regclass(%s)", (table,)).fetchone()
    return row is not None and row[0] is not None


def check_drift(
    loaded: LoadedConfig,
    *,
    source: psycopg.Connection[Any],
    target: psycopg.Connection[Any] | None = None,
    entities: list[ResolvedEntity] | None = None,
    contract: SourceContract | None = None,
) -> list[DriftReport]:
    """Compare every selected entity's source table with the contract and apply the policy.

    Raises :class:`SchemaDriftError` on a breaking change under ``dropped_or_retyped: fail``
    (or any new column under ``new_nullable_column: fail``) before anything is written.
    ``target`` is where bronze lives (for ``add_and_warn``); without it new columns only warn.
    """
    cfg = loaded.config
    if contract is None:
        path = contract_path(loaded)
        contract = load_contract(path) if path is not None and path.exists() else None
    schema = contract.source_schema if contract else cfg.source.schema_name
    selected = entities or [e for e in cfg.resolved_entities() if e.entity.enabled]
    reports: list[DriftReport] = []
    breaking: list[str] = []
    for ent in selected:
        table = ent.entity.source_table
        live = read_columns(source, schema, table)
        if not live:
            raise SchemaDriftError(f"source table {schema}.{table} is missing")
        expected = contract.types(table) if contract else {}
        diff = compare_schema(ent.entity, live, expected, ignore=list(expected))
        have = {c.name for c in live}
        report = DriftReport(
            ent.name,
            f"{schema}.{table}",
            new=list(diff.new),
            dropped_mapped=list(diff.missing),
            dropped_unmapped=[c for c in expected if c not in have and c not in diff.missing],
            retyped=dict(diff.retyped),
        )
        policy = ent.schema_drift
        if report.new:
            if policy.new_nullable_column == "fail":
                breaking.append(report.describe())
            elif policy.new_nullable_column in ("add_and_warn", "warn"):
                log.warning("schema drift: new source columns", extra={"detail": report.describe()})
                if (
                    policy.new_nullable_column == "add_and_warn"
                    and target is not None
                    and _exists(target, ent.entity.bronze)
                ):
                    types = {c.name: c.data_type for c in live}
                    for name in report.new:
                        _bronze_add(target, ent.entity.bronze, name, types[name])
                        report.added_to_bronze.append(name)
        if report.breaking:
            if policy.dropped_or_retyped == "fail":
                breaking.append(report.describe())
            else:
                log.warning("schema drift", extra={"detail": report.describe()})
        reports.append(report)
    if breaking:
        raise SchemaDriftError("source schema drift: " + " | ".join(breaking))
    return reports
