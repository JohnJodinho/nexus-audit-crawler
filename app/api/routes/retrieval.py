"""Hybrid retrieval endpoint for the query layer (Phase 2).

POST /api/crawls/{crawl_id}/retrieve runs BM25 (``ts_rank`` over the
chunk ``search_vector``) and dense vector search (cosine distance over
the 768-dim BGE embedding) over the same context-prefixed chunks, fuses
them with Reciprocal Rank Fusion (k=60, equal weights), reranks the
fused top 50 with the cross-encoder, and returns the top 10-20 chunks
with their source page and chunk offsets so answers can cite them.

Graceful degradation: when no chunk in the crawl has an embedding, or
the embedding service is not configured, retrieval falls back to
BM25-only and says so in the response (``retrieval_mode`` is
``bm25_only`` and ``embeddings_available`` is false). A reranker
failure also degrades to fused order instead of failing the request.

This endpoint reads chunks only. It does not depend on Phase 1: the
BM25 leg uses the chunk ``search_vector`` (migration 6), not
``pages.search_vector`` (migration 5). Page-level content search and
this chunk retrieval complement each other.
"""

from __future__ import annotations

import logging
from typing import Any

from fastapi import APIRouter, Depends
from pydantic import BaseModel, Field
from sqlalchemy import desc, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app import reason_codes
from app.api.deps import get_db
from app.api.routes.inspection import _require_crawl
from app.embedding_client import (
    EmbeddingError,
    embedding_configured,
    get_embedding_client,
)
from app.models.schema import Page, PageChunk
from app.retrieval import (
    BM25_TOP_N,
    DEFAULT_LIMIT,
    MAX_LIMIT,
    RERANK_CANDIDATES,
    VECTOR_TOP_N,
    fuse_bm25_vector,
)
from app.tracing import trace_span

log = logging.getLogger("audit_crawler.retrieval")

router = APIRouter()


class RetrieveRequest(BaseModel):
    query: str = Field(..., min_length=1)
    limit: int = Field(DEFAULT_LIMIT, ge=1, le=MAX_LIMIT)
    use_reranker: bool = True


async def _bm25_ids(
    db: AsyncSession, crawl_uuid, query: str
) -> list[int]:
    """Top BM25 chunk ids for the query, best first."""
    ts_query = func.plainto_tsquery("english", query)
    rank = func.ts_rank(PageChunk.search_vector, ts_query)
    rows = (
        await db.execute(
            select(PageChunk.id, rank.label("rank"))
            .where(
                PageChunk.crawl_id == crawl_uuid,
                PageChunk.search_vector.op("@@")(ts_query),
            )
            .order_by(desc(rank))
            .limit(BM25_TOP_N)
        )
    ).all()
    return [row[0] for row in rows]


async def _vector_ids(
    db: AsyncSession, crawl_uuid, query_vector: list[float]
) -> list[int]:
    """Top vector chunk ids for the query embedding, best first."""
    rows = (
        await db.execute(
            select(PageChunk.id)
            .where(
                PageChunk.crawl_id == crawl_uuid,
                PageChunk.embedding.is_not(None),
            )
            .order_by(PageChunk.embedding.cosine_distance(query_vector))
            .limit(VECTOR_TOP_N)
        )
    ).all()
    return [row[0] for row in rows]


async def run_retrieval(
    db: AsyncSession,
    crawl_uuid,
    query: str,
    limit: int,
    use_reranker: bool,
) -> dict[str, Any]:
    """Run hybrid retrieval for a crawl and return the endpoint payload.

    Shared by the retrieve endpoint and the ask endpoint so both rank
    the same way. ``crawl_uuid`` must already be validated. One span
    for the retrieval layer, so the BM25, vector and rerank legs nest
    under it in the request trace. The implementation lives in
    _run_retrieval.
    """
    with trace_span(
        "retrieval", {"crawl_id": str(crawl_uuid), "limit": limit}
    ):
        return await _run_retrieval(db, crawl_uuid, query, limit, use_reranker)


async def _run_retrieval(
    db: AsyncSession,
    crawl_uuid,
    query: str,
    limit: int,
    use_reranker: bool,
) -> dict[str, Any]:
    """Hybrid retrieval for a crawl, traced by run_retrieval."""
    wanted = limit
    crawl_id = str(crawl_uuid)

    with trace_span("retrieval.bm25", {"crawl_id": crawl_id}):
        bm25_ids = await _bm25_ids(db, crawl_uuid, query)

    vector_ids: list[int] = []
    embeddings_available = False
    # The reason the retrieval degraded, when a leg failed or never
    # ran. It is carried on the payload so the ask endpoint can
    # propagate it, and so a degraded retrieval explains itself.
    degraded_reason: dict[str, str] | None = None
    if embedding_configured():
        with trace_span("retrieval.vector", {"crawl_id": crawl_id}):
            try:
                client = get_embedding_client()
                query_vector = await client.embed_query(query)
                vector_ids = await _vector_ids(db, crawl_uuid, query_vector)
                embeddings_available = True
            except EmbeddingError as exc:
                log.warning(
                    "[RETRIEVE] Embedding leg failed for crawl %s, "
                    "degrading to BM25-only: %s",
                    crawl_id,
                    exc,
                )
                degraded_reason = reason_codes.reason(
                    reason_codes.EMBEDDING_ERROR,
                    "Embedding leg failed, retrieval ran BM25-only.",
                )
    else:
        degraded_reason = reason_codes.reason(
            reason_codes.EMBEDDING_UNCONFIGURED,
            "Embedding service is not configured, retrieval ran BM25-only.",
        )

    fused = fuse_bm25_vector(bm25_ids, vector_ids)
    bm25_rank = {chunk_id: pos + 1 for pos, chunk_id in enumerate(bm25_ids)}
    vector_rank = {chunk_id: pos + 1 for pos, chunk_id in enumerate(vector_ids)}
    fused_score = dict(fused)
    candidate_ids = [chunk_id for chunk_id, _ in fused[:RERANK_CANDIDATES]]

    chunks: dict[int, PageChunk] = {}
    pages: dict[int, Page] = {}
    if candidate_ids:
        rows = (
            await db.execute(
                select(PageChunk, Page)
                .join(Page, Page.id == PageChunk.page_id)
                .where(PageChunk.id.in_(candidate_ids))
            )
        ).all()
        for chunk, page in rows:
            chunks[chunk.id] = chunk
            pages[chunk.id] = page

    ordered_ids = [cid for cid in candidate_ids if cid in chunks]

    reranked = False
    rerank_score: dict[int, float] = {}
    if use_reranker and ordered_ids and embedding_configured():
        with trace_span("retrieval.rerank", {"crawl_id": crawl_id}):
            try:
                client = get_embedding_client()
                scored = await client.rerank(
                    query,
                    [chunks[cid].text for cid in ordered_ids],
                    top_n=wanted,
                )
                ordered_ids = [ordered_ids[item["index"]] for item in scored]
                rerank_score = {
                    ordered_ids[pos]: item["score"] for pos, item in enumerate(scored)
                }
                reranked = True
            except EmbeddingError as exc:
                log.warning(
                    "[RETRIEVE] Reranker failed for crawl %s, keeping fused "
                    "order: %s",
                    crawl_id,
                    exc,
                )
                if degraded_reason is None:
                    code = reason_codes.for_embedding_error(exc)
                    if code == reason_codes.RERANKER_TOO_MANY_TOKENS:
                        detail = (
                            "Reranker rejected the request "
                            "(too_many_tokens), keeping fused order."
                        )
                    else:
                        detail = "Reranker failed, keeping fused order."
                    degraded_reason = reason_codes.reason(code, detail)

    ordered_ids = ordered_ids[:wanted]
    results: list[dict[str, Any]] = []
    for chunk_id in ordered_ids:
        chunk = chunks[chunk_id]
        page = pages[chunk_id]
        results.append(
            {
                "chunk_id": chunk.id,
                "page_id": chunk.page_id,
                "url": page.canonical_url,
                "title": (page.metadata_ or {}).get("title"),
                "heading_path": chunk.heading_path or [],
                "breadcrumb": chunk.breadcrumb,
                "snippet": chunk.text,
                "start_offset": chunk.start_offset,
                "end_offset": chunk.end_offset,
                "bm25_rank": bm25_rank.get(chunk_id),
                "vector_rank": vector_rank.get(chunk_id),
                "rrf_score": fused_score.get(chunk_id),
                "rerank_score": rerank_score.get(chunk_id),
            }
        )

    payload: dict[str, Any] = {
        "query": query,
        "crawl_id": crawl_id,
        "retrieval_mode": "hybrid" if embeddings_available else "bm25_only",
        "embeddings_available": embeddings_available,
        "reranked": reranked,
        "total_candidates": len(fused),
        "results": results,
    }
    if degraded_reason is not None:
        payload["reason"] = degraded_reason
    return payload


@router.post("/{crawl_id}/retrieve")
async def retrieve(
    crawl_id: str,
    payload: RetrieveRequest,
    db: AsyncSession = Depends(get_db),
):
    crawl_uuid = await _require_crawl(db, crawl_id)
    return await run_retrieval(
        db, crawl_uuid, payload.query, payload.limit, payload.use_reranker
    )
