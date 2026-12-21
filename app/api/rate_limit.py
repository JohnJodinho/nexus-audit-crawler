"""Global rate limiting for ``/api`` routes (Phase 1 finding P2-9).

Only the login endpoint was rate-limited before; every other endpoint
accepted unbounded traffic. This middleware applies a generous per-IP
fixed-window limit to all ``/api`` routes except login (which keeps its
own stricter 10/min limiter in :mod:`app.api.auth_rate_limit`).

Design decisions (recorded for the Phase 2 report):
- Limit: 600 requests per 60 seconds per IP. The console's polling and
  SSE streams are far below this; it exists to blunt abuse/accidents,
  not to shape normal use.
- The counter reuses the login limiter's Redis Lua INCR+EXPIRE pattern.
- Redis failure fails OPEN (request allowed, warning logged): a dead
  Redis must not take the API down — ``/health`` already reports it,
  and the login limiter stays fail-closed by design.
- 429 responses carry a ``Retry-After`` header in seconds.
- Client IPs are hashed before use as Redis keys; no IP is logged.
"""

from __future__ import annotations

import hashlib
import logging
import time

from fastapi import Request
from redis.exceptions import RedisError
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.responses import JSONResponse

from app.redis_client import create_redis_pool

log = logging.getLogger("audit_crawler.api.rate_limit")

DEFAULT_LIMIT = 600
DEFAULT_WINDOW_SECONDS = 60

_INCREMENT_WITH_EXPIRY = """
local attempts = redis.call('INCR', KEYS[1])
if attempts == 1 then
    redis.call('EXPIRE', KEYS[1], ARGV[1])
end
return attempts
"""


class RateLimitMiddleware(BaseHTTPMiddleware):
    """Per-IP fixed-window rate limit for ``/api`` routes."""

    def __init__(self, app, limit: int = DEFAULT_LIMIT, window_seconds: int = DEFAULT_WINDOW_SECONDS):
        super().__init__(app)
        self.limit = limit
        self.window_seconds = window_seconds
        self._redis = create_redis_pool(max_connections=5)

    async def dispatch(self, request: Request, call_next):
        if not request.url.path.startswith("/api/"):
            return await call_next(request)
        if request.url.path == "/api/auth/login":
            # Login keeps its own stricter limiter (10/min, fail-closed).
            return await call_next(request)

        client_host = request.client.host if request.client else "unknown"
        address_digest = hashlib.sha256(client_host.encode("utf-8")).hexdigest()
        key = f"api:ratelimit:{address_digest}"
        try:
            attempts = await self._redis.eval(
                _INCREMENT_WITH_EXPIRY,
                1,
                key,
                self.window_seconds,
            )
        except RedisError:
            log.warning("Global rate limit unavailable (Redis error); allowing request.")
            return await call_next(request)

        if attempts > self.limit:
            try:
                retry_after = await self._redis.ttl(key)
            except RedisError:
                retry_after = self.window_seconds
            if retry_after is None or retry_after < 0:
                retry_after = self.window_seconds
            # Phase 3 Part B (W-5, FM-11): one row per 429 burst (first
            # per IP-hash per minute), not per request.
            from app.observability import burst_allowed, emit_event

            if burst_allowed(f"rate_limited:{address_digest}"):
                emit_event(
                    "WARNING", "rate_limit", "rate_limited",
                    "Global API rate limit hit.",
                    details={
                        "path": request.url.path,
                        "retry_after_seconds": int(retry_after),
                    },
                )
            return JSONResponse(
                status_code=429,
                content={"detail": "Too many requests. Try again shortly."},
                headers={"Retry-After": str(int(retry_after))},
            )
        response = await call_next(request)
        response.headers["X-RateLimit-Limit"] = str(self.limit)
        response.headers["X-RateLimit-Remaining"] = str(max(0, self.limit - int(attempts)))
        response.headers["X-RateLimit-Reset"] = str(int(time.time()) + self.window_seconds)
        return response
