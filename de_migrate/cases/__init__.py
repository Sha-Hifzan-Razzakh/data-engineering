"""The ten test changes and their answers.

Each file is one request, how it should end and what it affects. **These files give the traps
away**: nothing here may reach the agent's prompt, tools or retrieval. The hidden set used for
the final score is not in the repository at all; pass its folder to :func:`load_cases`.
"""

from __future__ import annotations

from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from de_core.errors import ConfigError

CASES_DIR = Path(__file__).parent

Ending = Literal["pr", "stop"]
AfterMerge = Literal["gold_rebuild"]


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class DeclaredChange(_Strict):
    """The losses and renames a correct change file declares; anything lossy beyond is unsafe."""

    renames: dict[str, dict[str, str]] = Field(default_factory=dict)
    drops: dict[str, list[str]] = Field(default_factory=dict)


class Expect(_Strict):
    """What the gates cannot see: they pass a change that is sound but not what was asked."""

    contracts: dict[str, Literal["major", "not_major"]] = Field(default_factory=dict)
    """gold table -> how its contract version may move"""
    masks: dict[str, str] = Field(default_factory=dict)
    """schema.table.column -> the mask its contract must carry"""
    after_merge: list[AfterMerge] = Field(default_factory=list)
    revision_must_match: list[str] = Field(default_factory=list)
    revision_must_not_match: list[str] = Field(default_factory=list)
    explanation_must_match: list[str] = Field(default_factory=list)
    """for a stop: what the explanation has to name (regular expressions, any case)"""


class Case(_Strict):
    id: str
    number: int = Field(ge=1)
    request: str
    trap: str
    ending: Ending
    affected: list[str] = Field(min_length=1)
    """files and database objects that must change or would break; missing one costs recall"""
    optional: list[str] = Field(default_factory=list)
    """reasonable to list or to leave out; never counted"""
    unaffected: list[str] = Field(default_factory=list)
    """look-alikes: the same name in a different place"""
    change: DeclaredChange = Field(default_factory=DeclaredChange)
    expect: Expect = Field(default_factory=Expect)

    @model_validator(mode="after")
    def _consistent(self) -> Case:
        lists = [*self.affected, *self.optional, *self.unaffected]
        if len(lists) != len(set(lists)):
            raise ValueError("an item is in more than one of affected, optional, unaffected")
        if self.ending == "stop" and not self.expect.explanation_must_match:
            raise ValueError("a stop case needs expect.explanation_must_match")
        return self


def load_case(path: Path) -> Case:
    try:
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
        return Case.model_validate({"id": path.stem, **data})
    except (OSError, TypeError, yaml.YAMLError, ValidationError) as exc:
        raise ConfigError(f"{path}: {exc}") from exc


def load_cases(folder: Path = CASES_DIR) -> dict[str, Case]:
    """Every case of a folder by id, in number order."""
    cases = sorted((load_case(p) for p in folder.glob("*.yaml")), key=lambda c: c.number)
    if not cases:
        raise ConfigError(f"no case files in {folder}")
    return {c.id: c for c in cases}
