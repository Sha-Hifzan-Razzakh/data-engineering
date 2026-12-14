"""Load ``pipeline.yaml``: substitute ``${ENV}`` values, validate, hash."""

from __future__ import annotations

import hashlib
import json
import os
import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml
from pydantic import ValidationError

from de_core.config.models import PipelineConfig
from de_core.errors import ConfigError

_ENV_REF = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}")


@dataclass(frozen=True)
class LoadedConfig:
    """A validated config plus the hash that identifies it."""

    config: PipelineConfig
    config_hash: str
    path: Path | None = None


def config_hash(raw: Any) -> str:
    """SHA-256 of the YAML document normalised to sorted, compact JSON.

    Hashed before ``${ENV}`` substitution, so the hash identifies the config, not the secrets.
    """
    canonical = json.dumps(raw, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def substitute_env(value: Any, env: Mapping[str, str], *, require: bool = True) -> Any:
    """Replace ``${NAME}`` and ``${NAME:-default}`` in every string of a YAML tree."""
    if isinstance(value, dict):
        return {k: substitute_env(v, env, require=require) for k, v in value.items()}
    if isinstance(value, list):
        return [substitute_env(v, env, require=require) for v in value]
    if not isinstance(value, str):
        return value

    def repl(match: re.Match[str]) -> str:
        name, default = match.group(1), match.group(2)
        if name in env:
            return env[name]
        if default is not None:
            return default
        if require:
            raise ConfigError(f"environment variable {name} is not set")
        return match.group(0)

    return _ENV_REF.sub(repl, value)


def format_validation_error(exc: ValidationError) -> str:
    """One line per problem, each naming the field path, e.g. ``entities.0.columns.2.target``."""
    lines = []
    for err in exc.errors():
        loc = ".".join(str(part) for part in err["loc"]) or "<root>"
        lines.append(f"{loc}: {err['msg']}")
    return "invalid pipeline config:\n  " + "\n  ".join(lines)


def parse_config(
    text: str,
    *,
    env: Mapping[str, str] | None = None,
    require_env: bool = True,
    path: Path | None = None,
) -> LoadedConfig:
    """Validate a YAML string into a :class:`LoadedConfig`."""
    try:
        raw = yaml.safe_load(text)
    except yaml.YAMLError as exc:
        raise ConfigError(f"pipeline config is not valid YAML: {exc}") from exc
    if not isinstance(raw, dict):
        raise ConfigError("pipeline config must be a YAML mapping")
    digest = config_hash(raw)
    resolved = substitute_env(raw, os.environ if env is None else env, require=require_env)
    try:
        config = PipelineConfig.model_validate(resolved)
    except ValidationError as exc:
        raise ConfigError(format_validation_error(exc)) from exc
    return LoadedConfig(config=config, config_hash=digest, path=path)


def load_config(
    path: str | Path,
    *,
    env: Mapping[str, str] | None = None,
    require_env: bool = True,
) -> LoadedConfig:
    """Read and validate a ``pipeline.yaml`` file."""
    file = Path(path)
    try:
        text = file.read_text(encoding="utf-8")
    except OSError as exc:
        raise ConfigError(f"cannot read pipeline config {file}: {exc}") from exc
    return parse_config(text, env=env, require_env=require_env, path=file)
