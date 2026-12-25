from collections.abc import Callable

import jwt
from fastapi import Depends, Query, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from app.common.errors import AppError
from app.common.security import AuthActor, Role, decode_access_token

_bearer_scheme = HTTPBearer(auto_error=False)


def _decode_or_raise(request: Request, token: str) -> AuthActor:
    settings = request.app.state.settings
    try:
        return decode_access_token(settings, token)
    except jwt.ExpiredSignatureError as exc:
        raise AppError(401, "TOKEN_EXPIRED", "Authentication token has expired") from exc
    except jwt.InvalidTokenError as exc:
        raise AppError(401, "INVALID_TOKEN", "Invalid authentication token") from exc


async def get_current_actor(
    request: Request,
    credentials: HTTPAuthorizationCredentials | None = Depends(_bearer_scheme),
) -> AuthActor:
    if credentials is None or credentials.scheme.lower() != "bearer":
        raise AppError(401, "UNAUTHORIZED", "Missing Bearer authentication token")
    return _decode_or_raise(request, credentials.credentials)


async def get_current_actor_sse(
    request: Request,
    credentials: HTTPAuthorizationCredentials | None = Depends(_bearer_scheme),
    token: str | None = Query(
        default=None,
        description="Optional JWT query fallback for browser EventSource clients only",
    ),
) -> AuthActor:
    if credentials is not None and credentials.scheme.lower() == "bearer":
        return _decode_or_raise(request, credentials.credentials)
    if token:
        return _decode_or_raise(request, token)
    raise AppError(401, "UNAUTHORIZED", "Missing authentication token")


def require_roles(*allowed_roles: Role) -> Callable[..., AuthActor]:
    async def _checker(actor: AuthActor = Depends(get_current_actor)) -> AuthActor:
        if actor.role not in allowed_roles:
            raise AppError(
                403,
                "FORBIDDEN",
                f"Role '{actor.role}' is not permitted for this action",
                details={"required_roles": list(allowed_roles)},
            )
        return actor

    return _checker
