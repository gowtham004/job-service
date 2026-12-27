import hashlib
import logging
import secrets
from functools import lru_cache

import redis
from fastapi import Depends, HTTPException, Response, Security, status
from fastapi.security import APIKeyHeader
from redis.exceptions import RedisError

from app.config import settings

logger = logging.getLogger(__name__)

api_key_header = APIKeyHeader(name="X-API-Key", auto_error=False)

# Atomic fixed-window counter: guarantees every key gets a TTL
_RATE_LIMIT_LUA = """
local current = redis.call("INCR", KEYS[1])
local ttl = redis.call("TTL", KEYS[1])
if current == 1 or ttl < 0 then
    redis.call("EXPIRE", KEYS[1], ARGV[1])
    ttl = tonumber(ARGV[1])
end
return {current, ttl}
"""


@lru_cache(maxsize=1)
def get_redis_client() -> redis.Redis:
    return redis.from_url(
        settings.redis_url,
        decode_responses=True,
        socket_connect_timeout=1.0,
        socket_timeout=1.0,
    )


def build_rate_limit_key(api_key: str) -> str:
    key_id = hashlib.sha256(api_key.encode("utf-8")).hexdigest()[:16]
    return f"ratelimit:{key_id}"


def verify_api_key(x_api_key: str | None = Security(api_key_header)) -> str:
    if not x_api_key:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing API key",
        )
    if not secrets.compare_digest(
        x_api_key.encode("utf-8"),
        settings.api_key.encode("utf-8"),
    ):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid API key",
        )
    return x_api_key


def enforce_rate_limit(
    response: Response,
    api_key: str = Depends(verify_api_key),
) -> str:
    redis_key = build_rate_limit_key(api_key)
    limit = settings.rate_limit_requests
    window = settings.rate_limit_window_seconds

    try:
        current, ttl = get_redis_client().eval(_RATE_LIMIT_LUA, 1, redis_key, window)
        current = int(current)
        ttl = max(int(ttl), 1)
    except RedisError as exc:
        # Fail open so a transient Redis outage doesn't take down authenticated API traffic
        logger.warning(
            "rate_limiter_unavailable",
            extra={"data": {"error": type(exc).__name__}},
        )
        return api_key

    remaining = max(limit - current, 0)
    if current > limit:
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail="Rate limit exceeded",
            headers={
                "Retry-After": str(ttl),
                "X-RateLimit-Limit": str(limit),
                "X-RateLimit-Remaining": "0",
            },
        )

    response.headers["X-RateLimit-Limit"] = str(limit)
    response.headers["X-RateLimit-Remaining"] = str(remaining)
    return api_key
