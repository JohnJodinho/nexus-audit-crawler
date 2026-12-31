"""First-party operator authentication endpoints."""

from __future__ import annotations

import asyncio
import hashlib
import logging
import time
from typing import Literal

from fastapi import APIRouter, HTTPException, Request, Response, status
from pydantic import BaseModel, Field

from app.api.auth import (
    AuthConfigurationError,
    ensure_auth_configured,
    issue_access_token,
    verify_operator_credentials,
)
from app.api.auth_rate_limit import enforce_login_rate_limit
from app.config import settings
from app.observability import burst_allowed, emit_event

log = logging.getLogger("audit_crawler.api.auth")

router = APIRouter(prefix="/api/auth", tags=["Authentication"])


class LoginRequest(BaseModel):
    """Operator credentials submitted through the hosted console login form."""

    username: str = Field(min_length=1, max_length=128)
    password: str = Field(min_length=1, max_length=1024)
    # Requested token scope: "read" for read-only clients such as an
    # MCP client that only asks and reads, "full" for the console and
    # anything that also writes. Defaults to "full"; anything else is
    # rejected with 422 by the Literal type.
    scope: Literal["read", "full"] = "full"


class LoginResponse(BaseModel):
    """Bearer token returned after successful login.

    Its lifetime follows ACCESS_TOKEN_TTL_SECONDS (env var, default
    1 hour). The login handler sets expires_in from settings, so the
    value in the response always matches the issued token.
    """

    access_token: str
    token_type: Literal["bearer"] = "bearer"
    # Schema default is the config default (3600 s / 1 hour). The live
    # value is set explicitly by the login handler.
    expires_in: int = 3600
    # The scope granted on this token, echoing the login request.
    scope: Literal["read", "full"] = "full"


def _authentication_unavailable(exc: AuthConfigurationError) -> HTTPException:
    log.error("%s", exc)
    return HTTPException(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        detail="API authentication is not configured.",
    )


def _client_address_digest(request: Request) -> str:
    """SHA-256 of the connecting IP (never logged raw; same as the limiters)."""
    client_host = request.client.host if request.client else "unknown"
    return hashlib.sha256(client_host.encode("utf-8")).hexdigest()


@router.post("/login", response_model=LoginResponse)
async def login(
    credentials: LoginRequest,
    request: Request,
    response: Response,
) -> LoginResponse:
    """Verify the configured operator password and issue an in-memory-use token.

    Phase 3 Part B (W-5): every attempt records a ``login_completed`` row
    with per-stage timings — the measurement that settles L3 (the ~10 s
    login, FM-06). No username, no IP and no password hash is recorded.
    Login 429/503 rows are burst-bounded (once per IP-hash per minute).
    """
    started = time.perf_counter()
    rate_limit_ms: float | None = None
    password_verify_ms: float | None = None
    outcome = "invalid"
    try:
        ensure_auth_configured()
        rate_start = time.perf_counter()
        try:
            await enforce_login_rate_limit(request)
        except HTTPException as exc:
            # Burst-bounded: a brute-force burst must not flood the table.
            if exc.status_code == status.HTTP_429_TOO_MANY_REQUESTS:
                if burst_allowed(f"login_rate_limited:{_client_address_digest(request)}"):
                    emit_event(
                        "WARNING", "auth", "login_rate_limited",
                        "Login rate limit hit.",
                        details={"outcome": "rate_limited"},
                    )
            elif exc.status_code == status.HTTP_503_SERVICE_UNAVAILABLE:
                if burst_allowed(f"login_unavailable:{_client_address_digest(request)}"):
                    emit_event(
                        "ERROR", "auth", "login_unavailable",
                        "Login temporarily unavailable (rate limiter error).",
                        details={"outcome": "unavailable"},
                    )
            raise
        rate_limit_ms = round((time.perf_counter() - rate_start) * 1000, 3)
        verify_start = time.perf_counter()
        subject = await asyncio.to_thread(
            verify_operator_credentials,
            credentials.username,
            credentials.password,
        )
        password_verify_ms = round((time.perf_counter() - verify_start) * 1000, 3)
        if subject is None:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid username or password.",
            )
        outcome = "ok"
        response.headers["Cache-Control"] = "no-store"
        response.headers["Pragma"] = "no-cache"
        return LoginResponse(
            access_token=issue_access_token(subject, scope=credentials.scope),
            expires_in=settings.ACCESS_TOKEN_TTL_SECONDS,
            scope=credentials.scope,
        )
    except AuthConfigurationError as exc:
        raise _authentication_unavailable(exc) from exc
    finally:
        duration_ms = round((time.perf_counter() - started) * 1000, 3)
        emit_event(
            "INFO", "auth", "login_completed",
            f"Login attempt finished ({outcome}).",
            details={
                "duration_ms": duration_ms,
                "rate_limit_ms": rate_limit_ms,
                "password_verify_ms": password_verify_ms,
                "outcome": outcome,
            },
        )
