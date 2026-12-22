"""Typed config for counterparty matching (``specs/.../P5-counterparty-master/match/``)."""

from __future__ import annotations

from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from de_core.errors import ConfigError
from e1.p5.common import pipeline_path

SourceName = Literal["cfpb", "fdic", "gleif", "dld_developer", "dld_office"]
BlockingRule = Literal["first_token_country", "shared_identifier", "website_domain"]
DeterministicKey = Literal["lei", "fdic_cert", "registry_id"]


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class SourceConfig(_Model):
    name: SourceName
    table: str
    key: str
    distinct: bool = False
    filter: str | None = None


class StandardiseConfig(_Model):
    upper: bool = True
    strip_punctuation: bool = True
    replace: dict[str, str] = Field(default_factory=lambda: {"&": " AND "})
    drop_suffixes: tuple[str, ...] = ()
    stop_words: tuple[str, ...] = ("THE", "OF")


class BlockingConfig(_Model):
    rules: tuple[BlockingRule, ...] = ("first_token_country", "shared_identifier")
    pair_budget: int = Field(default=200_000, gt=0)
    split_block_over: int = Field(default=5_000, gt=0)
    same_source_allowed: tuple[SourceName, ...] = ("dld_developer",)


class Weights(_Model):
    name: float = Field(default=0.6, ge=0)
    tokens: float = Field(default=0.3, ge=0)
    location: float = Field(default=0.1, ge=0)

    @model_validator(mode="after")
    def _sum_to_one(self) -> Weights:
        if abs(self.name + self.tokens + self.location - 1.0) > 1e-9:
            raise ValueError("scoring weights must sum to 1")
        return self


class ScoringConfig(_Model):
    deterministic: tuple[DeterministicKey, ...] = ("lei", "fdic_cert", "registry_id")
    weights: Weights = Field(default_factory=Weights)
    unknown_location: Literal["renormalise", "zero"] = "renormalise"


class Thresholds(_Model):
    auto_match: float = Field(default=0.92, gt=0, le=1)
    review: float = Field(default=0.80, gt=0, le=1)

    @model_validator(mode="after")
    def _ordered(self) -> Thresholds:
        if self.review >= self.auto_match:
            raise ValueError("thresholds.review must be below thresholds.auto_match")
        return self


class ClusteringConfig(_Model):
    """Step 5 settings: the giant-cluster guard and review staleness (rules M05, M07)."""

    max_cluster_size: int = Field(default=25, gt=1)
    review_stale_days: int = Field(default=14, gt=0)


class EvaluationConfig(_Model):
    """Steps 7-8 settings: the labelled-pair regression (rule M06) and metric bands.

    ``labelled_pairs`` is relative to the repository root; when the file is missing the
    evaluation is skipped with a warning and precision/recall aren't recorded.
    """

    labelled_pairs: str | None = "tests/e1/p5/fixtures/labelled_pairs.csv"
    min_precision: float = Field(default=0.95, gt=0, le=1)
    min_recall: float = Field(default=0.85, gt=0, le=1)
    match_rate_drift: float = Field(default=0.10, gt=0, le=1)


class MatchConfig(_Model):
    pipeline: str
    owner: str = "hifzan"
    description: str | None = None
    schedule: str | None = None
    sources: tuple[SourceConfig, ...]
    standardise: StandardiseConfig = Field(default_factory=StandardiseConfig)
    blocking: BlockingConfig = Field(default_factory=BlockingConfig)
    scoring: ScoringConfig = Field(default_factory=ScoringConfig)
    thresholds: Thresholds = Field(default_factory=Thresholds)
    clustering: ClusteringConfig = Field(default_factory=ClusteringConfig)
    evaluation: EvaluationConfig = Field(default_factory=EvaluationConfig)

    def source(self, name: str) -> SourceConfig | None:
        return next((s for s in self.sources if s.name == name), None)


def load_match_config(path: str | Path | None = None) -> MatchConfig:
    """Read and validate the matching config; errors name the field."""
    file = Path(path) if path else pipeline_path("match")
    try:
        data = yaml.safe_load(file.read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError) as exc:
        raise ConfigError(f"cannot read {file}: {exc}") from exc
    try:
        return MatchConfig.model_validate(data)
    except ValidationError as exc:
        first = exc.errors()[0]
        where = ".".join(str(p) for p in first["loc"])
        raise ConfigError(f"{file}: {where}: {first['msg']}") from exc
