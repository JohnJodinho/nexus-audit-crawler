"""Tests for operator token scopes (Stage 3).

A token carries a scope claim, "read" or "full". Read tokens may only
read; full tokens may also write. Tokens issued before scopes existed
carry no claim and default to "full", so existing operator tokens keep
working unchanged.
"""

from __future__ import annotations

import pytest
from httpx import ASGITransport, AsyncClient

from app.api import auth
from app.api.app import create_app
from app.api.auth import (
    Principal,
    require_scope,
    scope_sufficient,
)
from app.config import settings
from app.mcp.auth import MCPScopeError, require_mcp_scope, set_mcp_principal

USERNAME = "operator"
SECRET = "test-secret-key-with-at-least-32-characters"


@pytest.fixture
def configure_auth(monkeypatch):
    monkeypatch.setattr(settings, "API_OPERATOR_USERNAME", USERNAME)
    monkeypatch.setattr(
        settings, "API_OPERATOR_PASSWORD_HASH", auth.hash_operator_password("correct horse battery staple")
    )
    monkeypatch.setattr(settings, "API_TOKEN_SECRET", SECRET)
    return USERNAME


def test_scope_rank():
    assert scope_sufficient("read", "read")
    assert scope_sufficient("full", "read")
    assert scope_sufficient("full", "full")
    assert not scope_sufficient("read", "full")


def test_issued_token_carries_scope(configure_auth):
    read_token = auth.issue_access_token(USERNAME, scope="read")
    _, claims = auth._verified_claims(read_token)
    assert claims["scope"] == "read"
    full_token = auth.issue_access_token(USERNAME, scope="full")
    _, claims = auth._verified_claims(full_token)
    assert claims["scope"] == "full"


def test_issued_token_defaults_to_full_scope(configure_auth):
    _, claims = auth._verified_claims(auth.issue_access_token(USERNAME))
    assert claims["scope"] == "full"


def test_principal_carries_scope(configure_auth):
    token = auth.issue_access_token(USERNAME, scope="read")
    _, claims = auth._verified_claims(token)
    principal = auth._operator_principal(claims, USERNAME)
    assert principal.scope == "read"
    assert principal.subject == USERNAME


def test_token_without_scope_claim_defaults_to_full(configure_auth):
    import datetime

    import jwt

    token = jwt.encode(
        {
            "iss": "nexus-audit-crawler-api",
            "aud": "nexus-management-console",
            "sub": USERNAME,
            "iat": datetime.datetime.now(datetime.UTC),
            "exp": datetime.datetime.now(datetime.UTC)
            + datetime.timedelta(seconds=3600),
        },
        SECRET,
        algorithm="HS256",
    )
    _, claims = auth._verified_claims(token)
    principal = auth._operator_principal(claims, USERNAME)
    assert principal.scope == "full"


def test_token_with_unknown_scope_is_rejected(configure_auth):
    import datetime

    import jwt

    token = jwt.encode(
        {
            "iss": "nexus-audit-crawler-api",
            "aud": "nexus-management-console",
            "sub": USERNAME,
            "scope": "admin",
            "iat": datetime.datetime.now(datetime.UTC),
            "exp": datetime.datetime.now(datetime.UTC)
            + datetime.timedelta(seconds=3600),
        },
        SECRET,
        algorithm="HS256",
    )
    _, claims = auth._verified_claims(token)
    with pytest.raises(Exception):
        auth._operator_principal(claims, USERNAME)


def test_issue_access_token_rejects_unknown_scope(configure_auth):
    with pytest.raises(ValueError):
        auth.issue_access_token(USERNAME, scope="admin")


@pytest.mark.asyncio
async def test_require_scope_allows_and_denies():
    read_principal = Principal(subject="op", scope="read")
    full_principal = Principal(subject="op", scope="full")
    allow_read = require_scope("read")
    allow_full = require_scope("full")
    assert await allow_read(read_principal) is read_principal
    assert await allow_read(full_principal) is full_principal
    assert await allow_full(full_principal) is full_principal
    with pytest.raises(Exception) as excinfo:
        await allow_full(read_principal)
    assert excinfo.value.status_code == 403


def test_require_mcp_scope_allows_without_principal():
    set_mcp_principal(None)
    require_mcp_scope("full")


def test_require_mcp_scope_denies_read_token_on_full():
    set_mcp_principal(Principal(subject="op", scope="read"))
    with pytest.raises(MCPScopeError) as excinfo:
        require_mcp_scope("full")
    assert "full" in str(excinfo.value)
    assert "read" in str(excinfo.value)
    set_mcp_principal(None)


def test_require_mcp_scope_allows_full_token():
    set_mcp_principal(Principal(subject="op", scope="full"))
    require_mcp_scope("full")
    require_mcp_scope("read")
    set_mcp_principal(None)


@pytest.mark.asyncio
async def test_login_accepts_scope_and_returns_it(configure_auth, monkeypatch):
    from unittest.mock import AsyncMock

    monkeypatch.setattr(
        "app.api.routes.auth.enforce_login_rate_limit",
        AsyncMock(return_value=None),
    )
    app = create_app()
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as http:
        resp = await http.post(
            "/api/auth/login",
            json={
                "username": USERNAME,
                "password": "correct horse battery staple",
                "scope": "read",
            },
        )
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["scope"] == "read"
        _, claims = auth._verified_claims(body["access_token"])
        assert claims["scope"] == "read"


@pytest.mark.asyncio
async def test_login_rejects_unknown_scope(configure_auth, monkeypatch):
    from unittest.mock import AsyncMock

    monkeypatch.setattr(
        "app.api.routes.auth.enforce_login_rate_limit",
        AsyncMock(return_value=None),
    )
    app = create_app()
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as http:
        resp = await http.post(
            "/api/auth/login",
            json={
                "username": USERNAME,
                "password": "correct horse battery staple",
                "scope": "admin",
            },
        )
        assert resp.status_code == 422
