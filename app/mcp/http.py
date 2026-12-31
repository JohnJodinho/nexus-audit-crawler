"""HTTP transport for the MCP server at /mcp.

The FastMCP streamable HTTP app is wrapped in an ASGI middleware that
verifies the operator JWT on every request before any MCP tool runs.
Only the FastAPI-issued operator token is accepted here: the
evaluation token is a machine-to-machine credential for the retrieve,
search and ask REST endpoints only, and it never reaches /mcp.

On success the verified principal (with its scope) is stored in the
MCP principal context variable for the request, so tool functions can
enforce scopes. On failure the middleware answers 401 itself and the
MCP app never sees the request.
"""

from __future__ import annotations

import json
from typing import Any, Callable

from app.api.auth import _operator_principal, _verified_claims
from app.mcp.auth import set_mcp_principal


async def _unauthorized_response(send: Callable) -> None:
    """Send a plain 401 JSON response over the ASGI channel."""
    body = json.dumps({"detail": "Invalid or missing bearer token."}).encode("utf-8")
    await send(
        {
            "type": "http.response.start",
            "status": 401,
            "headers": [
                (b"content-type", b"application/json"),
                (b"content-length", str(len(body)).encode("ascii")),
                (b"www-authenticate", b"Bearer"),
            ],
        }
    )
    await send({"type": "http.response.body", "body": body})


class MCPAuthMiddleware:
    """ASGI middleware: verify the operator JWT, then run the MCP app."""

    def __init__(self, app: Any) -> None:
        self._app = app

    async def __call__(self, scope: dict, receive: Callable, send: Callable) -> None:
        if scope.get("type") != "http":
            await self._app(scope, receive, send)
            return
        token: str | None = None
        for name, value in scope.get("headers", []):
            if name.lower() == b"authorization":
                scheme, _, credentials = value.decode("latin-1").partition(" ")
                if scheme.lower() == "bearer" and credentials:
                    token = credentials
                break
        if token is None:
            await _unauthorized_response(send)
            return
        try:
            configured_username, claims = _verified_claims(token)
            principal = _operator_principal(claims, configured_username)
        except Exception:
            await _unauthorized_response(send)
            return
        set_mcp_principal(principal)
        await self._app(scope, receive, send)


def get_mcp_session_manager():
    """Return the MCP session manager, creating it if needed.

    The manager is created lazily by streamable_http_app() and shared
    by every app instance in the process. It must run (see its run()
    context manager) for /mcp to serve requests. Returns None when the
    MCP SDK is not installed.
    """
    from app.mcp.server import mcp

    if mcp is None:
        return None
    if mcp._session_manager is None:
        mcp.streamable_http_app()
    return mcp._session_manager


def create_mcp_http_app() -> Any:
    """Return the MCP streamable HTTP app wrapped in its auth middleware.

    Returns None when the MCP SDK is not installed, so the caller can
    skip the /mcp mount instead of failing startup.
    """
    from app.mcp.server import mcp

    if mcp is None:
        return None
    return MCPAuthMiddleware(mcp.streamable_http_app())
