import time

from fastapi import Request

from app.common.errors import AppError

# Atomic fixed-window counter script in Redis.
_RATE_LIMIT_LUA = """
local current = redis.call('INCR', KEYS[1])
if current == 1 then
    redis.call('EXPIRE', KEYS[1], ARGV[1])
end
local ttl = redis.call('TTL', KEYS[1])
return {current, ttl}
"""


async def enforce_rate_limit(
    request: Request,
    *,
    bucket: str,
    limit: int,
    window_seconds: int = 60,
    identifier: str | None = None,
) -> None:
    settings = request.app.state.settings
    if not settings.rate_limit_enabled:
        return

    client_id = identifier or (request.client.host if request.client else "unknown")
    window_slot = int(time.time()) // window_seconds
    key = f"rl:{bucket}:{client_id}:{window_slot}"
    redis = request.app.state.redis.client
    try:
        current, ttl = await redis.eval(_RATE_LIMIT_LUA, 1, key, window_seconds)
    except Exception:
        # Fail open if Redis briefly blips so core traffic isn't dropped.
        return

    remaining = max(0, limit - int(current))
    reset_in = max(1, int(ttl) if int(ttl) > 0 else window_seconds)
    request.state.rate_limit_headers = {
        "X-RateLimit-Limit": str(limit),
        "X-RateLimit-Remaining": str(remaining),
        "X-RateLimit-Reset": str(reset_in),
    }
    if int(current) > limit:
        raise AppError(
            status_code=429,
            code="RATE_LIMITED",
            message=f"Rate limit exceeded ({limit} requests per {window_seconds}s)",
            details={"bucket": bucket, "retry_after_seconds": reset_in},
            headers={
                "Retry-After": str(reset_in),
                "X-RateLimit-Limit": str(limit),
                "X-RateLimit-Remaining": "0",
                "X-RateLimit-Reset": str(reset_in),
            },
        )
