import hashlib
import hmac
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Literal

import jwt
from pwdlib import PasswordHash

from app.config import Settings

Role = Literal["customer", "restaurant", "rider", "admin"]

_password_hasher = PasswordHash.recommended()


@dataclass(frozen=True)
class AuthActor:
    user_id: str
    actor_id: str  # For riders: riders.id; for restaurants: restaurants.id; else users.id
    role: Role
    email: str | None = None


def hash_password(password: str) -> str:
    return _password_hasher.hash(password)


def verify_password(password: str, password_hash: str) -> bool:
    try:
        return _password_hasher.verify(password, password_hash)
    except Exception:
        return False


def create_access_token(
    settings: Settings,
    *,
    user_id: str,
    actor_id: str,
    role: Role,
    email: str | None = None,
) -> str:
    now = datetime.now(UTC)
    payload: dict[str, object] = {
        "sub": actor_id,
        "uid": user_id,
        "role": role,
        "iat": int(now.timestamp()),
        "exp": int((now + timedelta(hours=settings.jwt_expiry_hours)).timestamp()),
    }
    if email:
        payload["email"] = email
    return jwt.encode(payload, settings.jwt_secret, algorithm=settings.jwt_algorithm)


def decode_access_token(settings: Settings, token: str) -> AuthActor:
    payload = jwt.decode(
        token,
        settings.jwt_secret,
        algorithms=[settings.jwt_algorithm],
        options={"require": ["sub", "role", "exp"]},
    )
    role = payload["role"]
    if role not in ("customer", "restaurant", "rider", "admin"):
        raise jwt.InvalidTokenError("Invalid role claim")
    actor_id = str(payload["sub"])
    user_id = str(payload.get("uid", actor_id))
    return AuthActor(
        user_id=user_id,
        actor_id=actor_id,
        role=role,
        email=payload.get("email"),
    )


def compute_webhook_signature(secret: str, timestamp: int, raw_body: bytes) -> str:
    signed_payload = f"{timestamp}.".encode() + raw_body
    return hmac.new(secret.encode("utf-8"), signed_payload, hashlib.sha256).hexdigest()


def parse_signature_header(header_value: str) -> tuple[int, str] | None:
    """Parse X-Signature formatted as: t=<unix seconds>,v1=<hex hmac>."""
    if not header_value:
        return None
    parts: dict[str, str] = {}
    for segment in header_value.split(","):
        if "=" not in segment:
            continue
        k, v = segment.strip().split("=", 1)
        parts[k.strip()] = v.strip()
    t_str = parts.get("t")
    v1 = parts.get("v1")
    if not t_str or not v1 or not t_str.isdigit():
        return None
    return int(t_str), v1.lower()


def verify_webhook_signature(
    *,
    secret: str,
    header_value: str | None,
    raw_body: bytes,
    tolerance_seconds: int = 300,
    now_seconds: int | None = None,
) -> tuple[bool, str]:
    """Validate HMAC-SHA256 signature and timestamp replay window."""
    if not header_value:
        return False, "Missing X-Signature header"
    parsed = parse_signature_header(header_value)
    if parsed is None:
        return False, "Malformed X-Signature header (expected t=<unix>,v1=<hex>)"
    timestamp, provided_sig = parsed
    now_ts = int(time.time()) if now_seconds is None else now_seconds
    if abs(now_ts - timestamp) > tolerance_seconds:
        return False, "Webhook timestamp outside allowed tolerance window"
    expected_sig = compute_webhook_signature(secret, timestamp, raw_body)
    if not hmac.compare_digest(expected_sig, provided_sig):
        return False, "Webhook signature verification failed"
    return True, "ok"
