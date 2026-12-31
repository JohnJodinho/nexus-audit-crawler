"""Tests for the MCP query tools (Stage 3).

The ask, retrieve, list crawls, list entities and entity graph tools
run the same service code as the REST endpoints, in process. These
tests patch the query layer at its boundary and check the tools pass
the arguments through and return the response verbatim, with the trace
id and reason intact. Scope enforcement is tested here too: a read
token cannot call the write tool start_audit.
"""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from app.api.auth import Principal
from app.mcp.auth import MCPScopeError, set_mcp_principal
from app.mcp.server import (
    ask,
    get_entity_graph,
    list_crawls,
    list_entities,
    retrieve_chunks,
    start_audit,
)


@pytest.fixture(autouse=True)
def clear_mcp_principal():
    set_mcp_principal(None)
    yield
    set_mcp_principal(None)


def _db_session():
    session = MagicMock()
    return session


@pytest.mark.asyncio
async def test_mcp_ask_returns_response_verbatim():
    answer = {
        "question": "What is this business about?",
        "crawl_id": "crawl-1",
        "trace_id": "trace-abc",
        "route": "global",
        "verdict": "answered",
        "answer": "ZIT is a technology institute.",
        "evidence": [{"chunk_id": 1, "url": "https://www.zibeh.ng/"}],
        "enriched": False,
        "retrieval_mode": "hybrid",
    }
    with (
        patch("app.mcp.server.get_db_session") as mock_session,
        patch("app.mcp.server.mcp_query.ask_question", new_callable=AsyncMock) as mock_ask,
    ):
        mock_session.return_value.__aenter__.return_value = _db_session()
        mock_ask.return_value = answer
        res = await ask("crawl-1", "What is this business about?", multi_hop=True, limit=10)
        assert res["verdict"] == "answered"
        assert res["trace_id"] == "trace-abc"
        assert res["answer"] == "ZIT is a technology institute."
        mock_ask.assert_called_once()
        _, kwargs = mock_ask.call_args
        assert kwargs["multi_hop"] is True
        assert kwargs["limit"] == 10


@pytest.mark.asyncio
async def test_mcp_ask_carries_reason_when_not_stated():
    answer = {
        "question": "What is the airspeed velocity of an unladen swallow?",
        "crawl_id": "crawl-1",
        "trace_id": "trace-def",
        "verdict": "not_stated",
        "answer": "The site does not say.",
        "evidence": [],
        "reason": {"code": "not_covered", "detail": "No retrieved chunk scored above the coverage threshold."},
    }
    with (
        patch("app.mcp.server.get_db_session") as mock_session,
        patch("app.mcp.server.mcp_query.ask_question", new_callable=AsyncMock) as mock_ask,
    ):
        mock_session.return_value.__aenter__.return_value = _db_session()
        mock_ask.return_value = answer
        res = await ask("crawl-1", "What is the airspeed velocity of an unladen swallow?", multi_hop=False)
        assert res["verdict"] == "not_stated"
        assert res["reason"]["code"] == "not_covered"


@pytest.mark.asyncio
async def test_mcp_retrieve_chunks_returns_payload_with_trace_id():
    payload = {
        "query": "business",
        "crawl_id": "crawl-1",
        "retrieval_mode": "hybrid",
        "reranked": True,
        "total_candidates": 2,
        "results": [{"chunk_id": 1, "rerank_score": 4.5}, {"chunk_id": 2, "rerank_score": 1.2}],
        "trace_id": "trace-123",
    }
    with (
        patch("app.mcp.server.get_db_session") as mock_session,
        patch("app.mcp.server.mcp_query.retrieve_chunks", new_callable=AsyncMock) as mock_retrieve,
    ):
        mock_session.return_value.__aenter__.return_value = _db_session()
        mock_retrieve.return_value = payload
        res = await retrieve_chunks("crawl-1", "business", limit=10, use_reranker=True)
        assert res["trace_id"] == "trace-123"
        assert len(res["results"]) == 2
        assert res["results"][0]["rerank_score"] == 4.5


@pytest.mark.asyncio
async def test_mcp_list_crawls_returns_crawls():
    payload = {
        "total": 2,
        "limit": 20,
        "offset": 0,
        "crawls": [
            {"crawl_id": "crawl-1", "target_domain": "zibeh.ng", "status": "finished"},
            {"crawl_id": "crawl-2", "target_domain": "jouledynamics.me", "status": "finished"},
        ],
    }
    with (
        patch("app.mcp.server.get_db_session") as mock_session,
        patch("app.mcp.server.mcp_query.list_crawls_query", new_callable=AsyncMock) as mock_list,
    ):
        mock_session.return_value.__aenter__.return_value = _db_session()
        mock_list.return_value = payload
        res = await list_crawls(domain="zibeh.ng", limit=20, offset=0)
        assert res["total"] == 2
        assert res["crawls"][0]["target_domain"] == "zibeh.ng"


@pytest.mark.asyncio
async def test_mcp_list_entities_returns_entities():
    payload = {
        "crawl_id": "crawl-1",
        "total_entities": 2,
        "entities": [
            {"id": 1, "name": "Ernest Obagboye", "label": "PERSON", "mention_count": 5},
            {"id": 2, "name": "ZIT", "label": "ORG", "mention_count": 12},
        ],
    }
    with (
        patch("app.mcp.server.get_db_session") as mock_session,
        patch("app.mcp.server.mcp_query.list_entities_query", new_callable=AsyncMock) as mock_list,
    ):
        mock_session.return_value.__aenter__.return_value = _db_session()
        mock_list.return_value = payload
        res = await list_entities("crawl-1", limit=100)
        assert res["total_entities"] == 2
        assert res["entities"][0]["name"] == "Ernest Obagboye"


@pytest.mark.asyncio
async def test_mcp_get_entity_graph_returns_nodes_and_edges():
    payload = {
        "crawl_id": "crawl-1",
        "total_nodes": 2,
        "total_edges": 1,
        "nodes": [
            {"id": 1, "name": "Ernest Obagboye", "label": "PERSON", "mention_count": 5},
            {"id": 2, "name": "ZIT", "label": "ORG", "mention_count": 12},
        ],
        "edges": [
            {"source": "Ernest Obagboye", "target": "ZIT", "relation": "works_at", "role": "COO", "weight": 3},
        ],
    }
    with (
        patch("app.mcp.server.get_db_session") as mock_session,
        patch("app.mcp.server.mcp_query.get_entity_graph_query", new_callable=AsyncMock) as mock_graph,
    ):
        mock_session.return_value.__aenter__.return_value = _db_session()
        mock_graph.return_value = payload
        res = await get_entity_graph("crawl-1")
        assert res["total_nodes"] == 2
        assert res["total_edges"] == 1
        assert res["edges"][0]["role"] == "COO"


@pytest.mark.asyncio
async def test_mcp_read_token_cannot_start_audit():
    set_mcp_principal(Principal(subject="op", scope="read"))
    with patch("app.mcp.server.api_start_audit", new_callable=AsyncMock) as mock_fn:
        with pytest.raises(MCPScopeError):
            await start_audit("https://example.com")
        mock_fn.assert_not_called()


@pytest.mark.asyncio
async def test_mcp_full_token_can_start_audit():
    set_mcp_principal(Principal(subject="op", scope="full"))
    with patch("app.mcp.server.api_start_audit", new_callable=AsyncMock) as mock_fn:
        mock_fn.return_value = {"crawl_id": "crawl-9", "status": "queued"}
        res = await start_audit("https://example.com")
        assert res["crawl_id"] == "crawl-9"
        mock_fn.assert_called_once()


@pytest.mark.asyncio
async def test_mcp_read_token_can_ask():
    set_mcp_principal(Principal(subject="op", scope="read"))
    answer = {
        "question": "What is this business about?",
        "crawl_id": "crawl-1",
        "trace_id": "trace-xyz",
        "verdict": "answered",
        "answer": "ZIT is a technology institute.",
        "evidence": [],
    }
    with (
        patch("app.mcp.server.get_db_session") as mock_session,
        patch("app.mcp.server.mcp_query.ask_question", new_callable=AsyncMock) as mock_ask,
    ):
        mock_session.return_value.__aenter__.return_value = _db_session()
        mock_ask.return_value = answer
        res = await ask("crawl-1", "What is this business about?")
        assert res["verdict"] == "answered"
