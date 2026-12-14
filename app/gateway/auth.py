"""OAuth2 / OIDC bearer-token validation (JWT access tokens)."""
import asyncio
from dataclasses import dataclass

import jwt
from fastapi import Depends, HTTPException
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from ..core.config import get_settings

settings = get_settings()
_bearer = HTTPBearer(auto_error=False)
_jwks_client: jwt.PyJWKClient | None = None


@dataclass
class Principal:
    user_id: str
    tenant_id: str
    scopes: set[str]


def validate_auth_configuration() -> None:
    if settings.auth_mode not in {"dev", "oidc"}:
        raise RuntimeError(f"unknown AUTH_MODE '{settings.auth_mode}'")
    if settings.auth_mode == "oidc" and not all(
        (settings.oidc_jwks_url, settings.oidc_issuer, settings.oidc_audience)
    ):
        raise RuntimeError("AUTH_MODE=oidc requires OIDC_JWKS_URL, OIDC_ISSUER and OIDC_AUDIENCE")


def _decode(token: str) -> dict:
    validate_auth_configuration()
    require = {"require": ["exp", "sub"]}
    if settings.auth_mode == "dev":
        # Shared-secret tokens, only for local development.
        return jwt.decode(token, settings.jwt_secret, algorithms=["HS256"], options=require)
    if settings.auth_mode == "oidc":
        global _jwks_client
        if _jwks_client is None:
            _jwks_client = jwt.PyJWKClient(settings.oidc_jwks_url)  # caches the provider's public keys
        key = _jwks_client.get_signing_key_from_jwt(token).key
        return jwt.decode(
            token,
            key,
            algorithms=["RS256", "ES256"],
            audience=settings.oidc_audience,
            issuer=settings.oidc_issuer,
            options=require,
        )
    raise RuntimeError(f"unknown AUTH_MODE '{settings.auth_mode}'")


async def get_principal(creds: HTTPAuthorizationCredentials | None = Depends(_bearer)) -> Principal:
    if creds is None:
        raise HTTPException(401, "missing bearer token", headers={"WWW-Authenticate": "Bearer"})
    try:
        # PyJWT is synchronous (and may fetch keys over the network), so run it in a thread.
        claims = await asyncio.to_thread(_decode, creds.credentials)
    except jwt.PyJWTError:
        raise HTTPException(401, "invalid or expired token", headers={"WWW-Authenticate": "Bearer"})

    scopes = set(str(claims.get("scope", "")).split()) | set(claims.get("roles", []))
    if settings.required_scope not in scopes:
        raise HTTPException(403, f"missing scope '{settings.required_scope}'")
    tenant_id = claims.get("tenant_id")
    if not tenant_id:
        raise HTTPException(403, "token has no tenant_id claim")
    return Principal(user_id=str(claims["sub"]), tenant_id=str(tenant_id), scopes=scopes)
