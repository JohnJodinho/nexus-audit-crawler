"""In-process implementations for the MCP query tools.

These functions run the same service code as the REST endpoints, in
the same process, so an MCP call shares the request trace, the reason
codes and the ranking with an identical REST call. They take a database
session explicitly, so the MCP server can open one per tool call and
the tools stay testable without a live server.

The ask path is the Phase 3 ask endpoint logic: the question is routed
by NER plus rules, retrieval runs with the coverage gate, enrichment
runs on demand when the first pass does not cover, and multi-hop splits
the question with the LLM into at most 3 sub-questions. The answer
comes only from the retrieved chunks and the entity graph, with a
citation per claim. "The site does not say" is a valid answer.
"""

from __future__ import annotations

from typing import Any, Optional

from sqlalchemy.ext.asyncio import AsyncSession

from app.api.routes.ask import _answer_single_hop
from app.api.routes.crawls import list_crawls as _list_crawls_route
from app.api.routes.entities import get_entity_graph as _get_entity_graph_route
from app.api.routes.entities import list_entities as _list_entities_route
from app.api.routes.inspection import _require_crawl
from app.api.routes.retrieval import run_retrieval
from app.enrichment import site_name_for_crawl
from app.multi_hop import run_multi_hop
from app.tracing import current_trace_id, trace_span


async def ask_question(
    db: AsyncSession,
    crawl_id: str,
    question: str,
    multi_hop: bool = True,
    limit: int = 10,
) -> dict[str, Any]:
    """Answer a question about a crawled site, as the ask endpoint does.

    Returns the ask response verbatim: verdict, answer, evidence,
    route, enrichment, trace_id and reason when one applies.
    """
    crawl_uuid = await _require_crawl(db, crawl_id)
    site_name = await site_name_for_crawl(db, crawl_uuid)
    with trace_span(
        "mcp.ask", {"crawl_id": crawl_id, "multi_hop": multi_hop}
    ):
        if multi_hop:
            return await run_multi_hop(
                db, crawl_uuid, question, limit, True, site_name=site_name
            )
        return await _answer_single_hop(
            db, crawl_uuid, crawl_id, question, limit, site_name
        )


async def retrieve_chunks(
    db: AsyncSession,
    crawl_id: str,
    query: str,
    limit: int = 10,
    use_reranker: bool = True,
) -> dict[str, Any]:
    """Run hybrid retrieval for a crawl and return the ranked chunks.

    Returns the retrieve payload plus the request trace id, which the
    REST retrieve endpoint carries only in the X-Trace-Id header.
    """
    crawl_uuid = await _require_crawl(db, crawl_id)
    with trace_span("mcp.retrieve", {"crawl_id": crawl_id}):
        result = await run_retrieval(
            db, crawl_uuid, query, limit, use_reranker
        )
    result["trace_id"] = current_trace_id()
    return result


async def list_crawls_query(
    db: AsyncSession,
    domain: Optional[str] = None,
    status: Optional[str] = None,
    limit: int = 20,
    offset: int = 0,
) -> dict[str, Any]:
    """List crawls with the same filtering and pagination as the REST endpoint."""
    with trace_span("mcp.list_crawls", {}):
        response = await _list_crawls_route(
            domain=domain, status_filter=status, limit=limit, offset=offset, db=db
        )
    return response.model_dump(mode="json")


async def list_entities_query(
    db: AsyncSession,
    crawl_id: str,
    limit: int = 100,
) -> dict[str, Any]:
    """Distinct entities in a crawl, most mentioned first."""
    with trace_span("mcp.list_entities", {"crawl_id": crawl_id}):
        return await _list_entities_route(crawl_id=crawl_id, limit=limit, db=db)


async def get_entity_graph_query(
    db: AsyncSession,
    crawl_id: str,
) -> dict[str, Any]:
    """Entity graph for a crawl: nodes and edges with names resolved."""
    with trace_span("mcp.entity_graph", {"crawl_id": crawl_id}):
        return await _get_entity_graph_route(crawl_id=crawl_id, db=db)
