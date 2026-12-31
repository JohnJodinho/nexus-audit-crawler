"""
app/mcp/server.py
=================
FastMCP Server exposing deterministic Nexus audit tools to ChatGPT and MCP-compatible agents.
"""

from __future__ import annotations

import sys
from typing import Any, Dict, Optional

try:
    from mcp.server.fastmcp import FastMCP
except (ImportError, ModuleNotFoundError):
    try:
        from mcp.server.mcpserver import MCPServer as FastMCP
    except (ImportError, ModuleNotFoundError):
        FastMCP = None

mcp = FastMCP("Nexus Audit Server") if FastMCP else None

from app.mcp.auth import SCOPE_FULL, SCOPE_READ, require_mcp_scope
from app.mcp import query as mcp_query
from app.db.engine import get_db_session
from app.mcp.client import (
    api_get_audit_findings,
    api_get_audit_status,
    api_get_audit_summary,
    api_get_finding,
    api_get_page_audit,
    api_start_audit,
)




@mcp.tool()
async def start_audit(url: str, max_pages: int = 15, max_depth: int = 2, worker_count: int = 2) -> Dict[str, Any]:
    """
    Trigger a new deterministic audit crawl for a target URL.

    Parameters:
    - url: The starting seed URL (e.g. 'https://example.com')
    - max_pages: Maximum number of pages to crawl (default: 15)
    - max_depth: Maximum link hop depth (default: 2)
    - worker_count: Number of concurrent workers (default: 2)

    Returns:
    - crawl_id: The unique crawl identifier
    - status: 'queued'
    - estimated_scope: Scope configuration
    """
    # Write tool: only a token with the full scope may start a crawl.
    require_mcp_scope(SCOPE_FULL)
    return await api_start_audit(
        url=url,
        max_pages=max_pages,
        max_depth=max_depth,
        worker_count=worker_count,
    )


@mcp.tool()
async def get_audit_status(crawl_id: str) -> Dict[str, Any]:
    """
    Check runtime progress of an audit crawl and get the recommended agent action.

    Parameters:
    - crawl_id: The crawl ID returned by start_audit

    Returns (live progress, same corrected source as the REST status endpoint):
    - status: 'queued' | 'running' | 'draining' | 'consolidating' | 'finished' | 'failed'
    - progress: Float between 0.0 and 1.0
    - pages_discovered: Number of URLs discovered so far (live mid-crawl)
    - pages_processed: Number of pages crawled and audited so far
    - pages_failed: Number of pages that failed processing so far
    - pages_excluded: Number of URLs found but not processed (excluded)
    - excluded_by_reason: Per-reason counts for excluded URLs (e.g. MAX_DEPTH_REACHED)
    - pages_queued: Number of URLs still waiting to be processed
    - findings_count: Number of issues detected so far
    - discovery_complete: False while discovery is still running (pages_discovered
      is a running count, not a total); True once the total is final
    - elapsed_seconds: Seconds from crawl start to finish (terminal) or now (live)
    - next_recommended_action: 'wait' (keep polling) | 'retrieve' (audit complete, ready to inspect) | 'none'
    """
    require_mcp_scope(SCOPE_READ)
    return await api_get_audit_status(crawl_id=crawl_id)


@mcp.tool()
async def get_audit_summary(crawl_id: str) -> Dict[str, Any]:
    """
    Retrieve structured rollup summary of an audit crawl:
    Total pages with issues, category breakdowns (SEO, security, performance),
    severity breakdown (critical, warning, info), and top 5 priority findings.

    Parameters:
    - crawl_id: The crawl ID to inspect

    Also returns live progress (same corrected source as get_audit_status):
    pages_discovered / pages_processed / pages_failed / findings_count so far,
    pages_excluded / excluded_by_reason / pages_queued inventory accounting,
    discovery_complete (False while discovery is still running), and
    elapsed_seconds.
    """
    require_mcp_scope(SCOPE_READ)
    return await api_get_audit_summary(crawl_id=crawl_id)


@mcp.tool()
async def get_audit_findings(
    crawl_id: str,
    category: Optional[str] = None,
    severity: Optional[str] = None,
    canvas_zone: Optional[str] = None,
    status: Optional[str] = None,
    page: int = 1,
    per_page: int = 50,
) -> Dict[str, Any]:
    """
    Retrieve paginated audit findings with optional category, severity, canvas zone, or status filters.

    Parameters:
    - crawl_id: The crawl ID
    - category: Optional filter ('seo' | 'security' | 'performance' | 'accessibility')
    - severity: Optional filter ('critical' | 'warning' | 'info')
    - canvas_zone: Optional filter ('head' | 'content' | 'nav' | 'footer' | 'server')
    - status: Optional filter ('open' | 'approved' | 'rejected' | 'pending_review')
    - page: Page number (1-indexed, default: 1)
    - per_page: Findings per page (default: 50, max: 200)
    """
    require_mcp_scope(SCOPE_READ)
    return await api_get_audit_findings(
        crawl_id=crawl_id,
        category=category,
        severity=severity,
        canvas_zone=canvas_zone,
        status=status,
        page=page,
        per_page=per_page,
    )


@mcp.tool()
async def get_finding(crawl_id: str, finding_id: str) -> Dict[str, Any]:
    """
    Retrieve complete details for a single finding, including DOM selector,
    observed vs expected evidence, and proposed remediation diff.

    Parameters:
    - crawl_id: The crawl ID
    - finding_id: The unique finding identifier (e.g. '456:seo.missing_h1')
    """
    require_mcp_scope(SCOPE_READ)
    return await api_get_finding(crawl_id=crawl_id, finding_id=finding_id)


@mcp.tool()
async def get_page_audit(crawl_id: str, page_id: int) -> Dict[str, Any]:
    """
    Retrieve full audit results for a specific page, including all page-level findings,
    extracted contacts (emails, phone numbers), and Appwrite blob storage pointers.

    Parameters:
    - crawl_id: The crawl ID
    - page_id: The integer page ID
    """
    require_mcp_scope(SCOPE_READ)
    return await api_get_page_audit(crawl_id=crawl_id, page_id=page_id)


@mcp.tool()
async def ask(
    crawl_id: str,
    question: str,
    multi_hop: bool = True,
    limit: int = 10,
) -> Dict[str, Any]:
    """
    Ask a natural-language question about a crawled site, answered only
    from what the site says, with a citation per claim.

    The question goes through the GraphRAG query layer: deterministic
    routing by NER plus rules, hybrid retrieval with the coverage gate,
    LLM enrichment on demand when the first pass does not cover, and,
    with multi_hop, an LLM split into at most 3 sub-questions plus a
    graph hop for people and role questions. The LLM never writes the
    answer. "The site does not say" is a valid answer.

    Parameters:
    - crawl_id: The crawl ID to ask about
    - question: The question, e.g. 'What is this business about, and who are the key decision makers?'
    - multi_hop: Split compound questions into sub-questions (default: True)
    - limit: Retrieved chunks per hop (default: 10)

    Returns the ask response: verdict, answer, evidence, route,
    enrichment, trace_id, and a reason code when the answer is
    not_stated or a leg degraded.
    """
    require_mcp_scope(SCOPE_READ)
    async with get_db_session() as db:
        return await mcp_query.ask_question(
            db, crawl_id, question, multi_hop=multi_hop, limit=limit
        )


@mcp.tool()
async def retrieve_chunks(
    crawl_id: str,
    query: str,
    limit: int = 10,
    use_reranker: bool = True,
) -> Dict[str, Any]:
    """
    Retrieve the ranked chunks for a query on a crawled site, without
    answering. Hybrid retrieval: BM25 plus dense vector, fused with
    reciprocal rank, then a cross-encoder rerank over the fused top
    candidates. Chunking and ranking are frozen and never change.

    Parameters:
    - crawl_id: The crawl ID to search
    - query: The search query
    - limit: Chunks to return (default: 10)
    - use_reranker: Rerank the fused candidates (default: True)

    Returns the retrieve payload: the ranked chunks with their BM25,
    vector, RRF and rerank scores, the retrieval mode, the trace id,
    and a reason code when a leg degraded.
    """
    require_mcp_scope(SCOPE_READ)
    async with get_db_session() as db:
        return await mcp_query.retrieve_chunks(
            db, crawl_id, query, limit=limit, use_reranker=use_reranker
        )


@mcp.tool()
async def list_crawls(
    domain: Optional[str] = None,
    status: Optional[str] = None,
    limit: int = 20,
    offset: int = 0,
) -> Dict[str, Any]:
    """
    List crawls with optional domain and status filters, most recent first.

    Parameters:
    - domain: Filter by target domain, e.g. 'zibeh.ng'
    - status: Filter by crawl status, e.g. 'finished'
    - limit: Crawls to return (default: 20, max: 100)
    - offset: Page offset (default: 0)
    """
    require_mcp_scope(SCOPE_READ)
    async with get_db_session() as db:
        return await mcp_query.list_crawls_query(
            db, domain=domain, status=status, limit=limit, offset=offset
        )


@mcp.tool()
async def list_entities(
    crawl_id: str,
    limit: int = 100,
) -> Dict[str, Any]:
    """
    List the people and organisations extracted from a crawl, most
    mentioned first. Entities come from deterministic extraction
    (formal patterns, page structure, small NER model), never a
    keyword list.

    Parameters:
    - crawl_id: The crawl ID
    - limit: Entities to return (default: 100, max: 1000)
    """
    require_mcp_scope(SCOPE_READ)
    async with get_db_session() as db:
        return await mcp_query.list_entities_query(db, crawl_id, limit=limit)


@mcp.tool()
async def get_entity_graph(
    crawl_id: str,
) -> Dict[str, Any]:
    """
    Get the entity graph for a crawl: the extracted people and
    organisations as nodes, and the edges between them with relation,
    role and weight.

    Parameters:
    - crawl_id: The crawl ID
    """
    require_mcp_scope(SCOPE_READ)
    async with get_db_session() as db:
        return await mcp_query.get_entity_graph_query(db, crawl_id)


def main():
    """CLI entry point for running the MCP server over stdio."""
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    mcp.run()


if __name__ == "__main__":
    main()
