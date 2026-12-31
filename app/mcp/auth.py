"""MCP principal and scope enforcement.

The /mcp HTTP endpoint authenticates every request with the operator
JWT (see app/mcp/http.py) and stores the verified principal in a
context variable, so tool functions can check the token scope without
taking the HTTP request as a parameter. The pattern matches the trace
id context variable in app/tracing.py: the middleware sets it, the
tools read it, and it lives only for the one request.

Scope rules: "read" allows read tools only (ask, retrieve, list crawls,
list entities, entity graph, and the audit read tools). "full" allows
those plus write tools (start_audit). A read token calling a write tool
gets a clear MCPScopeError, which the MCP client sees as a tool error.

When no principal is set, the scope check allows the call. That is the
stdio path (a local process the operator runs themselves) and direct
tool calls in tests, where there is no HTTP request to authenticate.
The /mcp HTTP endpoint always sets a principal, because its middleware
rejects unauthenticated requests with 401 before any tool runs.
"""

from __future__ import annotations

import contextvars
from typing import Optional

from app.api.auth import SCOPE_FULL, SCOPE_READ, Principal, scope_sufficient

_MCP_PRINCIPAL: contextvars.ContextVar[Optional[Principal]] = (
    contextvars.ContextVar("mcp_principal", default=None)
)


class MCPScopeError(ValueError):
    """Raised when the current token scope does not allow a tool."""


def set_mcp_principal(principal: Optional[Principal]) -> None:
    """Store the verified principal for this MCP request."""
    _MCP_PRINCIPAL.set(principal)


def current_mcp_principal() -> Optional[Principal]:
    """Return the principal for this MCP request, or None on stdio."""
    return _MCP_PRINCIPAL.get()


def require_mcp_scope(required: str) -> None:
    """Allow the call only when the current token scope covers ``required``.

    No principal means the stdio path or a direct test call, which is
    allowed. A principal with an insufficient scope raises MCPScopeError.
    """
    principal = current_mcp_principal()
    if principal is None:
        return
    if not scope_sufficient(principal.scope, required):
        raise MCPScopeError(
            f"This tool requires the {required} scope; "
            f"the current token has the {principal.scope} scope."
        )


__all__ = [
    "MCPScopeError",
    "SCOPE_FULL",
    "SCOPE_READ",
    "current_mcp_principal",
    "require_mcp_scope",
    "set_mcp_principal",
]
