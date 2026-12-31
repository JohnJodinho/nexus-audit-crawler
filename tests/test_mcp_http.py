"""End-to-end tests for the MCP server at /mcp (Stage 3).

A real MCP client (the MCP Python SDK) connects over streamable HTTP
to the FastAPI app in process, authenticates with the operator JWT,
lists the tools, and calls them. The ask path is exercised with the
service boundary mocked, as in test_ask.py: the transport, the auth,
the scope checks and the tool wiring are all real, while the retrieval
and LLM internals are covered by their own suites.
"""

from __future__ import annotations

import json
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, MagicMock, patch

import fakeredis.aioredis
import httpx
import pytest
import pytest_asyncio
from httpx import ASGITransport
from mcp import ClientSession
from mcp.client.streamable_http import streamablehttp_client

from app.api import auth
from app.api.app import create_app
from app.api.deps import get_db, get_redis
from app.config import settings

USERNAME = "operator"
PASSWORD = "correct horse battery staple"
SECRET = "test-secret-key-with-at-least-32-characters"
CRAWL_ID = "84a9f694-8c8e-5a87-87d2-7e1b58485c2f"

# All tests in this module share one event loop, so the module-scoped
# session manager fixture (which enters the MCP manager's run() once)
# is entered and exited in the same loop the tests run in. Without
# this, pytest-asyncio gives each test a fresh loop and the manager's
# task group cannot be exited from a different loop.
pytestmark = pytest.mark.asyncio(loop_scope="module")


@pytest_asyncio.fixture(scope="module", autouse=True)
async def mcp_session_manager_running():
    """Run the MCP session manager once for the whole module.

    The FastAPI lifespan enters the manager, but httpx ASGITransport
    never runs the lifespan, so the e2e tests enter it here instead.
    The manager's run() can only be called once per instance, so one
    module-scoped entry covers every test in this module. run() opens
    an anyio task group, which must be entered and exited in the same
    task, but a fixture's setup and teardown are awaited in different
    tasks, so run() is entered here in a dedicated background task
    and stopped by cancelling that task (the exit then runs inside
    it). The started event signals the manager is up before any test
    connects.
    """
    import asyncio

    from app.mcp.http import get_mcp_session_manager

    manager = get_mcp_session_manager()
    if manager is None:
        yield
        return

    started = asyncio.Event()

    async def _run():
        async with manager.run():
            started.set()
            await asyncio.Event().wait()

    task = asyncio.create_task(_run())
    await asyncio.wait_for(started.wait(), timeout=10)
    yield
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


@pytest.fixture
def configure_auth(monkeypatch):
    monkeypatch.setattr(settings, "API_OPERATOR_USERNAME", USERNAME)
    monkeypatch.setattr(
        settings,
        "API_OPERATOR_PASSWORD_HASH",
        auth.hash_operator_password(PASSWORD),
    )
    monkeypatch.setattr(settings, "API_TOKEN_SECRET", SECRET)
    return USERNAME


@pytest_asyncio.fixture
async def app_fixture(configure_auth):
    app = create_app()

    async def override_get_db():
        session = AsyncMock()
        session.add = MagicMock()
        session.commit = AsyncMock()
        yield session

    async def override_get_redis():
        client = fakeredis.aioredis.FakeRedis(decode_responses=True)
        yield client
        await client.aclose()

    app.dependency_overrides[get_db] = override_get_db
    app.dependency_overrides[get_redis] = override_get_redis
    return app


def _mcp_client_factory(app):
    """Build an httpx client bound to the FastAPI app, for the MCP SDK."""

    def factory(headers=None, timeout=None, auth=None):
        return httpx.AsyncClient(
            transport=ASGITransport(app=app),
            # The MCP server's DNS rebinding protection only allows
            # localhost, 127.0.0.1 and [::1] hosts (with a port). The
            # ASGI transport ignores the host, so this only sets the
            # Host header the server validates. "http://test" is
            # rejected with 421 Misdirected Request.
            base_url="http://localhost:8000",
            headers=headers,
            timeout=timeout,
        )

    return factory


@asynccontextmanager
async def _mcp_session(app, token):
    headers = {}
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    async with streamablehttp_client(
        "http://localhost:8000/mcp",
        headers=headers,
        httpx_client_factory=_mcp_client_factory(app),
    ) as (read_stream, write_stream, _get_session_id):
        async with ClientSession(read_stream, write_stream) as session:
            await session.initialize()
            yield session


def _tool_text(result) -> dict:
    """Parse the JSON text content of a tool call result."""
    assert result.content, "tool result has no content"
    assert result.isError is False, result.content
    return json.loads(result.content[0].text)


async def test_mcp_lists_all_tools(app_fixture):
    token = auth.issue_access_token(USERNAME, scope="full")
    async with _mcp_session(app_fixture, token) as session:
        tools = await session.list_tools()
        names = {tool.name for tool in tools.tools}
        assert names == {
            "start_audit",
            "get_audit_status",
            "get_audit_summary",
            "get_audit_findings",
            "get_finding",
            "get_page_audit",
            "ask",
            "retrieve_chunks",
            "list_crawls",
            "list_entities",
            "get_entity_graph",
        }


async def test_mcp_ask_returns_cited_answer(app_fixture):
    token = auth.issue_access_token(USERNAME, scope="full")
    answer = {
        "question": "What is this business about, and who are the key decision makers?",
        "crawl_id": CRAWL_ID,
        "trace_id": "trace-e2e-1",
        "route": "multi_hop",
        "verdict": "answered",
        "answer": "ZIT is a technology institute.",
        "evidence": [
            {"chunk_id": 11461, "page_id": 764, "url": "https://www.zibeh.ng/", "heading": "Welcome to ZIT"}
        ],
        "enriched": True,
        "retrieval_mode": "hybrid",
    }
    mock_session = AsyncMock()
    with (
        patch("app.mcp.server.get_db_session") as mock_get_db,
        patch("app.mcp.query._require_crawl", new_callable=AsyncMock) as mock_require,
        patch("app.mcp.query.site_name_for_crawl", new_callable=AsyncMock) as mock_site,
        patch("app.mcp.query.run_multi_hop", new_callable=AsyncMock) as mock_hop,
    ):
        mock_get_db.return_value.__aenter__.return_value = mock_session
        mock_require.return_value = MagicMock()
        mock_site.return_value = "zibeh.ng"
        mock_hop.return_value = answer
        async with _mcp_session(app_fixture, token) as session:
            result = await session.call_tool(
                "ask",
                {
                    "crawl_id": CRAWL_ID,
                    "question": "What is this business about, and who are the key decision makers?",
                    "multi_hop": True,
                    "limit": 10,
                },
            )
    body = _tool_text(result)
    assert body["verdict"] == "answered"
    assert body["trace_id"] == "trace-e2e-1"
    assert body["evidence"][0]["url"] == "https://www.zibeh.ng/"
    mock_hop.assert_called_once()


async def test_mcp_read_token_cannot_call_write_tool(app_fixture):
    token = auth.issue_access_token(USERNAME, scope="read")
    async with _mcp_session(app_fixture, token) as session:
        result = await session.call_tool(
            "start_audit", {"url": "https://example.com"}
        )
        assert result.isError is True
        assert "full" in result.content[0].text
        assert "read" in result.content[0].text


async def test_mcp_read_token_can_call_read_tools(app_fixture):
    token = auth.issue_access_token(USERNAME, scope="read")
    payload = {
        "crawl_id": CRAWL_ID,
        "total_entities": 0,
        "entities": [],
    }
    mock_session = AsyncMock()
    with (
        patch("app.mcp.server.get_db_session") as mock_get_db,
        patch("app.mcp.query.list_entities_query", new_callable=AsyncMock) as mock_list,
    ):
        mock_get_db.return_value.__aenter__.return_value = mock_session
        mock_list.return_value = payload
        async with _mcp_session(app_fixture, token) as session:
            result = await session.call_tool(
                "list_entities", {"crawl_id": CRAWL_ID, "limit": 100}
            )
    body = _tool_text(result)
    assert body["total_entities"] == 0
    assert body["entities"] == []


async def test_mcp_rejects_missing_token(app_fixture):
    """No operator token is rejected with 401 before any MCP handling."""
    body = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-03-26",
            "capabilities": {},
            "clientInfo": {"name": "test", "version": "1.0"},
        },
    }
    async with httpx.AsyncClient(
        transport=ASGITransport(app=app_fixture),
        base_url="http://localhost:8000",
    ) as client:
        response = await client.post(
            "/mcp",
            json=body,
            headers={"Accept": "application/json, text/event-stream"},
        )
    assert response.status_code == 401
    assert response.json()["detail"] == "Invalid or missing bearer token."
