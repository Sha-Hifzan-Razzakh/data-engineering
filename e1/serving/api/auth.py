# mypy: disallow-untyped-decorators=False
"""Bearer-token authentication mapped to roles and region scopes."""

from __future__ import annotations

import secrets
from typing import Annotated

from fastapi import Depends, HTTPException, Request, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from e1.serving.api.services import Principal
from e1.serving.api.settings import Settings

bearer = HTTPBearer(auto_error=False)


def get_settings(request: Request) -> Settings:
    settings: Settings = request.app.state.settings
    return settings


def get_principal(
    settings: Annotated[Settings, Depends(get_settings)],
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer)],
) -> Principal:
    unauthorized = HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="missing or invalid bearer token",
        headers={"WWW-Authenticate": "Bearer"},
    )
    if credentials is None:
        raise unauthorized
    presented = credentials.credentials.encode()
    for token, grant in settings.tokens.items():
        if secrets.compare_digest(presented, token.encode()):
            return Principal(role=grant.role, regions=grant.regions)
    raise unauthorized
