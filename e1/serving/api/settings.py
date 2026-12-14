"""API settings from environment variables (no secrets in code)."""

from __future__ import annotations

import os
from collections.abc import Mapping

from pydantic import BaseModel, Field, SecretStr

from e1.governance.salt import Salt
from e1.serving.masking import Role

ENV_DSN = "E1_API_DSN"
ENV_TOKENS = "E1_API_TOKENS"
ENV_SALT = "E1_HASH_SALT"


class TokenGrant(BaseModel):
    """What a bearer token may do: one role and, for analysts, the regions it sees."""

    role: Role
    regions: frozenset[str] = frozenset()

    @property
    def all_regions(self) -> bool:
        return not self.regions


class Settings(BaseModel):
    dsn: SecretStr
    salt: SecretStr
    tokens: dict[str, TokenGrant] = Field(repr=False)
    statement_timeout_ms: int = Field(default=5_000, ge=100, le=60_000)
    max_page_size: int = Field(default=500, ge=1, le=500)
    default_page_size: int = Field(default=100, ge=1, le=500)
    pool_size: int = Field(default=5, ge=1, le=50)

    def salt_value(self) -> str:
        return Salt(self.salt.get_secret_value()).value

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Settings:
        source = os.environ if env is None else env
        dsn = source.get(ENV_DSN) or source.get("E1BANK_DSN")
        if not dsn:
            raise LookupError(f"{ENV_DSN} (or E1BANK_DSN) is not set")
        salt = source.get(ENV_SALT)
        if not salt:
            raise LookupError(f"{ENV_SALT} is not set")
        return cls(
            dsn=SecretStr(dsn),
            salt=SecretStr(Salt(salt).value),
            tokens=parse_tokens(source.get(ENV_TOKENS, "")),
            statement_timeout_ms=int(source.get("E1_API_STATEMENT_TIMEOUT_MS", "5000")),
            max_page_size=int(source.get("E1_API_MAX_PAGE_SIZE", "500")),
        )


def parse_tokens(spec: str) -> dict[str, TokenGrant]:
    """Parse ``token=role[:Region A|Region B],token2=role``.

    Example: ``E1_API_TOKENS="t1=data_engineer,t2=analyst:Prague|south Moravia,t3=auditor"``.
    """
    grants: dict[str, TokenGrant] = {}
    for item in filter(None, (part.strip() for part in spec.split(","))):
        token, _, rest = item.partition("=")
        role, _, regions = rest.partition(":")
        if not token or not role:
            raise ValueError("each E1_API_TOKENS entry must look like token=role[:regions]")
        names = frozenset(r.strip() for r in regions.split("|") if r.strip())
        grants[token] = TokenGrant(role=Role(role), regions=names)
    return grants
