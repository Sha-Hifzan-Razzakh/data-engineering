"""Hashing-salt management for the id masks (P6 production feature: salt rotation).

Rotation keeps every version in gov.hash_salt: insert the new version, switch
``is_current`` in one statement, stamp ``retired_at`` on the old one. Masks hash on read,
so nothing stored is re-hashed; only exports made from masked views (Power BI extracts,
API caches) must be refreshed, which the plan lists. The salt value never appears in logs
or reprs.
"""

from __future__ import annotations

import importlib
import os
import re
import secrets
from collections.abc import MutableMapping
from dataclasses import dataclass, field
from typing import Any, Protocol

ENV_SALT = "E1_HASH_SALT"
ENV_VAULT_URL = "E1_KEY_VAULT_URL"
ENV_SECRET_NAME = "E1_SALT_SECRET_NAME"
DEFAULT_SECRET_NAME = "e1-hash-salt"

DOWNSTREAM_REFRESH: tuple[str, ...] = (
    "Power BI dataset refresh (segment report)",
    "Read-only API cache flush",
    "Any Parquet export taken from masked views",
)


@dataclass(frozen=True)
class Salt:
    """A salt value whose repr is redacted."""

    value: str = field(repr=False)

    def __post_init__(self) -> None:
        if not re.fullmatch(r"[0-9a-f]{32,128}", self.value):
            raise ValueError("salt must be 32-128 lowercase hex characters")

    def __str__(self) -> str:
        return "Salt(<redacted>)"


def new_salt() -> Salt:
    """32 random bytes as hex."""
    return Salt(secrets.token_hex(32))


class SaltProvider(Protocol):
    def current(self) -> Salt: ...

    def store(self, salt: Salt) -> None: ...


class EnvSaltProvider:
    """Local runs: the salt lives in the E1_HASH_SALT environment variable."""

    def __init__(self, env: MutableMapping[str, str] | None = None) -> None:
        self._env: MutableMapping[str, str] = env if env is not None else os.environ

    def current(self) -> Salt:
        value = self._env.get(ENV_SALT)
        if not value:
            raise LookupError(f"{ENV_SALT} is not set")
        return Salt(value)

    def store(self, salt: Salt) -> None:
        self._env[ENV_SALT] = salt.value


class KeyVaultSaltProvider:
    """Azure: the salt is a Key Vault secret read with DefaultAzureCredential."""

    def __init__(self, vault_url: str, secret_name: str = DEFAULT_SECRET_NAME) -> None:
        identity = importlib.import_module("azure.identity")
        kv = importlib.import_module("azure.keyvault.secrets")
        self._client: Any = kv.SecretClient(
            vault_url=vault_url, credential=identity.DefaultAzureCredential()
        )
        self._name = secret_name

    def current(self) -> Salt:
        return Salt(self._client.get_secret(self._name).value)

    def store(self, salt: Salt) -> None:
        self._client.set_secret(self._name, salt.value)


def azure_available() -> bool:
    try:
        importlib.import_module("azure.identity")
        importlib.import_module("azure.keyvault.secrets")
    except ImportError:
        return False
    return True


def choose_provider(env: dict[str, str] | None = None) -> SaltProvider:
    """Key Vault when a vault URL is configured and the Azure SDK is installed, else env."""
    e = env if env is not None else dict(os.environ)
    url = e.get(ENV_VAULT_URL)
    if url and azure_available():
        return KeyVaultSaltProvider(url, e.get(ENV_SECRET_NAME, DEFAULT_SECRET_NAME))
    return EnvSaltProvider(env)


@dataclass(frozen=True)
class RotationPlan:
    """Statements to run, in order, with named parameters (the salt is a parameter)."""

    new_version: int
    statements: tuple[str, ...]
    params: dict[str, object] = field(repr=False)
    refresh_downstream: tuple[str, ...] = DOWNSTREAM_REFRESH


def rotation_plan(catalog: str, current_version: int | None, salt: Salt) -> RotationPlan:
    """Plan a rotation from `current_version` (None on first use) to a new version."""
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog):
        raise ValueError(f"invalid catalog name {catalog!r}")
    table = f"{catalog}.gov.hash_salt"
    new_version = (current_version or 0) + 1
    statements = (
        f"INSERT INTO {table} (salt_version, salt, is_current, created_at, retired_at) "
        f"VALUES (:new_version, :salt, false, current_timestamp(), NULL)",
        f"UPDATE {table} SET is_current = (salt_version = :new_version)",
        f"UPDATE {table} SET retired_at = current_timestamp() "
        f"WHERE salt_version <> :new_version AND retired_at IS NULL",
    )
    return RotationPlan(new_version, statements, {"new_version": new_version, "salt": salt.value})
