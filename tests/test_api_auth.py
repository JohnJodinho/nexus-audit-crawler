from __future__ import annotations

import datetime
import logging
from typing import Any
from unittest.mock import AsyncMock

import jwt
import pytest
from fastapi import HTTPException, Request
from fastapi.security import HTTPAuthorizationCredentials
from httpx import ASGITransport, AsyncClient
from redis.exceptions import RedisError

import app.api.auth as auth
import app.api.auth_rate_limit as auth_rate_limit
from app.api.app import create_app
from app.config import Settings, settings


@pytest.fixture
def configure_auth(monkeypatch):
    username = "operator"
    password = "test-operator-password-123"
    password_hash = auth.hash_operator_password(password)
    secret = "test-secret-key-with-at-least-32-characters"
    monkeypatch.setattr(settings, "API_OPERATOR_USERNAME", username)
    monkeypatch.setattr(settings, "API_OPERATOR_PASSWORD_HASH", password_hash)
    monkeypatch.setattr(settings, "API_TOKEN_SECRET", secret)
    return username, password, secret


def _issue_token(
    secret: str,
    *,
    subject: str = "operator",
    expires_delta: datetime.timedelta = datetime.timedelta(minutes=5),
    extra_claims: dict[str, Any] | None = None,
) -> str:
    now = datetime.datetime.now(datetime.UTC)
    claims: dict[str, Any] = {
        "iss": auth._TOKEN_ISSUER,
        "aud": auth._TOKEN_AUDIENCE,
        "sub": subject,
        "iat": now,
        "exp": now + expires_delta,
    }
    if extra_claims:
        claims.update(extra_claims)
    return jwt.encode(claims, secret, algorithm="HS256")


def _request(path: str = "/api/crawls") -> Request:
    return Request(
        {
            "type": "http",
            "method": "GET",
            "path": path,
            "headers": [],
            "query_string": b"",
            "server": ("test", 80),
            "client": ("127.0.0.1", 1),
            "scheme": "http",
        }
    )


async def _authenticate(token: str | None, path: str = "/api/crawls"):
    credentials = (
        HTTPAuthorizationCredentials(scheme="Bearer", credentials=token)
        if token is not None
        else None
    )
    return await auth.require_authenticated_principal(_request(path), credentials)


@pytest.mark.asyncio
async def test_auth_accepts_fastapi_issued_operator_token(configure_auth):
    username, _, _ = configure_auth

    principal = await _authenticate(auth.issue_access_token(username))

    assert principal.subject == username
    assert principal.actor_type == "operator"


@pytest.mark.asyncio
async def test_auth_rejects_missing_malformed_expired_and_tampered_tokens(configure_auth):
    _, _, secret = configure_auth
    expired = _issue_token(
        secret,
        expires_delta=datetime.timedelta(seconds=-1),
    )
    valid_token = _issue_token(secret)
    altered_token = valid_token[:-1] + ("a" if valid_token[-1] != "a" else "b")

    for token in (None, "not-a-jwt", expired, altered_token):
        with pytest.raises(HTTPException) as response:
            await _authenticate(token)
        assert response.value.status_code == 401


@pytest.mark.asyncio
async def test_auth_rejects_wrong_subject_issuer_and_audience(configure_auth):
    _, _, secret = configure_auth
    wrong_subject = _issue_token(secret, subject="other-operator")
    wrong_issuer = _issue_token(secret, extra_claims={"iss": "https://untrusted.example"})
    wrong_audience = _issue_token(secret, extra_claims={"aud": "another-api"})

    for token in (wrong_subject, wrong_issuer, wrong_audience):
        with pytest.raises(HTTPException) as response:
            await _authenticate(token)
        assert response.value.status_code == 401


@pytest.mark.asyncio
async def test_auth_fails_closed_when_server_configuration_is_missing(monkeypatch):
    monkeypatch.setattr(settings, "API_OPERATOR_USERNAME", "")
    monkeypatch.setattr(settings, "API_OPERATOR_PASSWORD_HASH", "")
    monkeypatch.setattr(settings, "API_TOKEN_SECRET", "")

    with pytest.raises(HTTPException) as response:
        await _authenticate("signed-token")

    assert response.value.status_code == 503


def test_default_token_ttl_is_one_hour(monkeypatch):
    # ACCESS_TOKEN_TTL_SECONDS is an env var with a 3600 s (1 hour)
    # default. With no env var set, a fresh Settings instance must
    # report 3600. At deploy time the env var is removed (or set to
    # 3600) to revert to 1 hour, with no code change.
    monkeypatch.delenv("ACCESS_TOKEN_TTL_SECONDS", raising=False)
    assert Settings().ACCESS_TOKEN_TTL_SECONDS == 3600


@pytest.mark.asyncio
async def test_login_returns_48_hour_token_for_valid_credentials(
    configure_auth,
    monkeypatch,
):
    username, password, secret = configure_auth
    # The TTL comes from settings.ACCESS_TOKEN_TTL_SECONDS (env var,
    # default 3600). Here it is configured to 172800 s (48 hours, the
    # testing value decided 29 Dec 2026) and the login response must
    # report the configured value.
    monkeypatch.setattr(settings, "ACCESS_TOKEN_TTL_SECONDS", 172800)
    monkeypatch.setattr(
        "app.api.routes.auth.enforce_login_rate_limit",
        AsyncMock(return_value=None),
    )
    app = create_app()
    transport = ASGITransport(app=app)

    async with AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post(
            "/api/auth/login",
            json={"username": username, "password": password},
        )

    assert response.status_code == 200
    result = response.json()
    assert result["token_type"] == "bearer"
    assert result["expires_in"] == 172800
    assert response.headers["cache-control"] == "no-store"
    assert response.headers["pragma"] == "no-cache"
    principal = await _authenticate(result["access_token"])
    assert principal.subject == username


@pytest.mark.asyncio
async def test_login_returns_one_hour_token_by_default(
    configure_auth,
    monkeypatch,
):
    username, password, secret = configure_auth
    # With the TTL at its 3600 s default, login reports 3600 and the
    # issued token carries a 1-hour lifetime.
    monkeypatch.setattr(settings, "ACCESS_TOKEN_TTL_SECONDS", 3600)
    monkeypatch.setattr(
        "app.api.routes.auth.enforce_login_rate_limit",
        AsyncMock(return_value=None),
    )
    app = create_app()
    transport = ASGITransport(app=app)

    async with AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post(
            "/api/auth/login",
            json={"username": username, "password": password},
        )

    assert response.status_code == 200
    result = response.json()
    assert result["expires_in"] == 3600
    claims = jwt.decode(
        result["access_token"],
        secret,
        algorithms=["HS256"],
        audience=auth._TOKEN_AUDIENCE,
        issuer=auth._TOKEN_ISSUER,
    )
    assert claims["exp"] - claims["iat"] == 3600


@pytest.mark.asyncio
async def test_issued_token_expires_48_hours_after_issue(configure_auth, monkeypatch):
    username, _, secret = configure_auth
    monkeypatch.setattr(settings, "ACCESS_TOKEN_TTL_SECONDS", 172800)
    token = auth.issue_access_token(username)
    claims = jwt.decode(
        token,
        secret,
        algorithms=["HS256"],
        audience=auth._TOKEN_AUDIENCE,
        issuer=auth._TOKEN_ISSUER,
    )
    assert claims["exp"] - claims["iat"] == 172800


@pytest.mark.asyncio
async def test_login_rejects_invalid_password_without_disclosing_username(
    configure_auth,
    monkeypatch,
):
    username, _, _ = configure_auth
    monkeypatch.setattr(
        "app.api.routes.auth.enforce_login_rate_limit",
        AsyncMock(return_value=None),
    )
    app = create_app()
    transport = ASGITransport(app=app)

    async with AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post(
            "/api/auth/login",
            json={"username": username, "password": "wrong-password"},
        )

    assert response.status_code == 401
    assert response.json()["detail"] == "Invalid username or password."

    async with AsyncClient(transport=transport, base_url="http://test") as client:
        wrong_username = await client.post(
            "/api/auth/login",
            json={"username": "other-user", "password": "test-operator-password-123"},
        )

    assert wrong_username.status_code == 401
    assert wrong_username.json()["detail"] == "Invalid username or password."


@pytest.mark.asyncio
async def test_login_fails_closed_for_invalid_password_hash(monkeypatch):
    monkeypatch.setattr(settings, "API_OPERATOR_USERNAME", "operator")
    monkeypatch.setattr(settings, "API_OPERATOR_PASSWORD_HASH", "invalid-hash")
    monkeypatch.setattr(settings, "API_TOKEN_SECRET", "test-secret-key-with-at-least-32-characters")
    monkeypatch.setattr(
        "app.api.routes.auth.enforce_login_rate_limit",
        AsyncMock(return_value=None),
    )
    app = create_app()
    transport = ASGITransport(app=app)

    async with AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post(
            "/api/auth/login",
            json={"username": "operator", "password": "any-password"},
        )

    assert response.status_code == 503


def test_password_hash_requires_a_strong_password():
    with pytest.raises(ValueError):
        auth.hash_operator_password("too-short")


@pytest.mark.asyncio
async def test_login_rate_limit_uses_hashed_client_address_and_rejects_excess(
    monkeypatch,
):
    redis = AsyncMock()
    redis.eval.return_value = 11
    monkeypatch.setattr(
        auth_rate_limit,
        "create_redis_pool",
        lambda **_kwargs: redis,
    )

    with pytest.raises(HTTPException) as response:
        await auth_rate_limit.enforce_login_rate_limit(_request())

    assert response.value.status_code == 429
    key = redis.eval.await_args.args[2]
    assert key.startswith("api:auth:login:")
    assert "127.0.0.1" not in key
    redis.aclose.assert_awaited_once()


@pytest.mark.asyncio
async def test_login_rate_limit_logs_redis_failure_and_fails_closed(
    monkeypatch,
    caplog,
):
    redis = AsyncMock()
    redis.eval.side_effect = RedisError("Upstash connection refused")
    monkeypatch.setattr(
        auth_rate_limit,
        "create_redis_pool",
        lambda **_kwargs: redis,
    )

    with caplog.at_level(
        logging.ERROR,
        logger="audit_crawler.api.auth_rate_limit",
    ):
        with pytest.raises(HTTPException) as response:
            await auth_rate_limit.enforce_login_rate_limit(_request())

    assert response.value.status_code == 503
    assert response.value.detail == "Login is temporarily unavailable."
    assert "Redis-backed login rate limit failed" in caplog.text
    assert "Upstash connection refused" in caplog.text
    redis.aclose.assert_awaited_once()


@pytest.fixture
def configure_eval_token(monkeypatch):
    token = "eval-test-token-with-at-least-32-characters-long"
    monkeypatch.setattr(settings, "NEXUS_EVAL_TOKEN", token)
    return token


@pytest.mark.asyncio
async def test_eval_token_accepted_on_retrieve_path(
    configure_auth, configure_eval_token
):
    principal = await _authenticate(
        configure_eval_token, path="/api/crawls/some-crawl/retrieve"
    )

    assert principal.subject == "evaluation"
    assert principal.actor_type == "evaluation"


@pytest.mark.asyncio
async def test_eval_token_accepted_on_search_path(
    configure_auth, configure_eval_token
):
    principal = await _authenticate(
        configure_eval_token, path="/api/crawls/some-crawl/search"
    )

    assert principal.subject == "evaluation"
    assert principal.actor_type == "evaluation"


@pytest.mark.asyncio
async def test_eval_token_accepted_on_ask_path(
    configure_auth, configure_eval_token
):
    principal = await _authenticate(
        configure_eval_token, path="/api/crawls/some-crawl/ask"
    )

    assert principal.subject == "evaluation"
    assert principal.actor_type == "evaluation"


@pytest.mark.asyncio
async def test_eval_token_rejected_on_other_paths(
    configure_auth, configure_eval_token
):
    for path in ("/api/crawls", "/api/crawls/some-crawl", "/api/crawls/some-crawl/pages"):
        with pytest.raises(HTTPException) as response:
            await _authenticate(configure_eval_token, path=path)
        assert response.value.status_code == 401


@pytest.mark.asyncio
async def test_eval_token_rejected_when_not_configured(configure_auth, monkeypatch):
    monkeypatch.setattr(settings, "NEXUS_EVAL_TOKEN", "")

    with pytest.raises(HTTPException) as response:
        await _authenticate(
            "eval-test-token-with-at-least-32-characters-long",
            path="/api/crawls/some-crawl/retrieve",
        )
    assert response.value.status_code == 401


@pytest.mark.asyncio
async def test_wrong_eval_token_rejected_on_retrieve_path(
    configure_auth, configure_eval_token
):
    with pytest.raises(HTTPException) as response:
        await _authenticate(
            "a-different-token-value-that-does-not-match",
            path="/api/crawls/some-crawl/retrieve",
        )
    assert response.value.status_code == 401


@pytest.mark.asyncio
async def test_operator_jwt_still_accepted_on_retrieve_path(configure_auth):
    username, _, _ = configure_auth

    principal = await _authenticate(
        auth.issue_access_token(username), path="/api/crawls/some-crawl/retrieve"
    )

    assert principal.subject == username
    assert principal.actor_type == "operator"


@pytest.mark.asyncio
async def test_eval_token_does_not_weaken_operator_login(
    configure_auth, configure_eval_token
):
    username, _, _ = configure_auth

    principal = await _authenticate(
        auth.issue_access_token(username), path="/api/crawls/some-crawl"
    )

    assert principal.subject == username
    assert principal.actor_type == "operator"

    with pytest.raises(HTTPException) as response:
        await _authenticate("not-a-jwt", path="/api/crawls/some-crawl")
    assert response.value.status_code == 401
