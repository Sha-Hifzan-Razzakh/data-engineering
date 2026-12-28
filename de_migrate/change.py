"""What a change says it does: the part of the migration plan the gates check against.

The gates cannot tell a rename from a drop plus an add, or a planned loss from an accident, so
the author declares it. Anything the data shows that the file does not declare is a failure.
An example (``de-migrate check --change change.yaml``)::

    request: Rename gold.dim_account.card_type to highest_card_type
    renames:
      gold.dim_account: {card_type: highest_card_type}
"""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

from de_core.errors import ConfigError


class ChangeSpec(BaseModel):
    """Declared effects of one change. Tables are ``schema.table``; columns use the old name."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    request: str = Field(min_length=1)
    renames: dict[str, dict[str, str]] = Field(default_factory=dict)
    """table -> {old column: new column}"""
    drops: dict[str, list[str]] = Field(default_factory=dict)
    """table -> columns whose data is meant to go"""
    value_changes: dict[str, dict[str, int]] = Field(default_factory=dict)
    """table -> {column: how many rows get a different value}"""
    rollback_restores_data: bool = True
    """False when a downgrade brings the columns back but not what was in them"""

    @field_validator("renames", "drops", "value_changes")
    @classmethod
    def _qualified(cls, value: Mapping[str, object]) -> Mapping[str, object]:
        for table in value:
            if table.count(".") != 1 or not all(table.split(".")):
                raise ValueError(f"expected schema.table, got {table!r}")
        return value

    def lossy_columns(self, table: str) -> set[str]:
        """Old names of the columns whose old values the change does not keep."""
        return set(self.drops.get(table, ())) | set(self.value_changes.get(table, {}))


def load_change(path: Path) -> ChangeSpec:
    """Read a change file; a bad one raises :class:`ConfigError` listing every problem."""
    try:
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError) as exc:
        raise ConfigError(f"{path}: {exc}") from exc
    try:
        return ChangeSpec.model_validate(data)
    except ValidationError as exc:
        problems = "; ".join(
            f"{'.'.join(str(p) for p in e['loc']) or 'file'}: {e['msg']}" for e in exc.errors()
        )
        raise ConfigError(f"{path}: {problems}") from exc
