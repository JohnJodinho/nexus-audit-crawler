"""Ask endpoint for the query layer (Phase 3).

POST /api/crawls/{crawl_id}/ask answers a natural-language question
about a crawled site from the retrieved chunks only, with source pages
and citations. There is no LLM call at this stage: the answer is the
most relevant retrieved chunk, and "The site does not say" is a valid
answer when the retrieved evidence does not cover the question.

Routing is deterministic, NER plus rules, with a fallback to both.
A PERSON or ORG named entity in the question routes it local (the
question is about a specific entity). A question with no named entity
routes global (broad, about the site as a whole). When a local route
finds no covering evidence, the endpoint retries once with the entity
name appended to the query and the route becomes both.

The coverage gate is a fixed threshold: a reranked top chunk counts as
covering the question when its rerank score is above zero. When the
retriever is not reranking (BM25-only mode), any returned chunk counts
as covering, because BM25 only returns chunks that matched the query
terms. This threshold is fixed and explicit; it is not tuned per
question.
"""

from __future__ import annotations

import logging
from typing import Any

from fastapi import APIRouter, Depends
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import get_db
from app.api.routes.inspection import _require_crawl
from app.api.routes.retrieval import run_retrieval
from app.embedding_client import (
    EmbeddingError,
    embedding_configured,
    get_embedding_client,
)
from app.retrieval import DEFAULT_LIMIT, MAX_LIMIT

log = logging.getLogger("audit_crawler.ask")

router = APIRouter()

# Fixed coverage gate. A reranked top chunk covers the question when
# its cross-encoder score is above zero (relevant rather than not).
RERANK_RELEVANCE_THRESHOLD = 0.0
NOT_STATED_ANSWER = "The site does not say."


class AskRequest(BaseModel):
    question: str = Field(..., min_length=1)
    limit: int = Field(DEFAULT_LIMIT, ge=1, le=MAX_LIMIT)


async def _named_entities(question: str) -> list[dict[str, Any]]:
    """PERSON/ORG spans in the question, or an empty list when NER is off."""
    if not embedding_configured():
        return []
    try:
        client = get_embedding_client()
        return await client.extract_names(question)
    except EmbeddingError as exc:
        log.warning("[ASK] NER failed, routing global: %s", exc)
        return []


def _route_for(entities: list[dict[str, Any]]) -> str:
    """Local when the question names a person or organisation, else global."""
    for entity in entities:
        if entity.get("label") in ("PERSON", "ORG"):
            return "local"
    return "global"


def _covers(retrieval: dict[str, Any]) -> bool:
    """True when the top retrieved chunk covers the question."""
    results = retrieval.get("results") or []
    if not results:
        return False
    if retrieval.get("reranked"):
        top_score = results[0].get("rerank_score")
        return top_score is not None and top_score > RERANK_RELEVANCE_THRESHOLD
    return True


def _answer_text(retrieval: dict[str, Any], covered: bool) -> str:
    """Top evidence snippet when covered, else the not-stated answer."""
    if not covered:
        return NOT_STATED_ANSWER
    results = retrieval.get("results") or []
    return str(results[0].get("snippet", "") or "")


def _evidence(retrieval: dict[str, Any]) -> list[dict[str, Any]]:
    """Retrieved chunks as citations, best first, with their rank."""
    evidence: list[dict[str, Any]] = []
    for pos, result in enumerate(retrieval.get("results") or [], start=1):
        evidence.append(
            {
                "rank": pos,
                "chunk_id": result.get("chunk_id"),
                "page_id": result.get("page_id"),
                "url": result.get("url"),
                "title": result.get("title"),
                "heading_path": result.get("heading_path") or [],
                "snippet": result.get("snippet"),
                "bm25_rank": result.get("bm25_rank"),
                "vector_rank": result.get("vector_rank"),
                "rrf_score": result.get("rrf_score"),
                "rerank_score": result.get("rerank_score"),
            }
        )
    return evidence


@router.post("/{crawl_id}/ask")
async def ask(
    crawl_id: str,
    payload: AskRequest,
    db: AsyncSession = Depends(get_db),
):
    crawl_uuid = await _require_crawl(db, crawl_id)
    question = payload.question
    entities = await _named_entities(question)
    route = _route_for(entities)

    retrieval = await run_retrieval(
        db, crawl_uuid, question, payload.limit, True
    )
    covered = _covers(retrieval)

    # Fallback to both: a local route with no covering evidence retries
    # once with the named entity appended to the query, to focus the
    # retrieval on that entity.
    if route == "local" and not covered and entities:
        entity_text = str(entities[0].get("text", "") or "").strip()
        if entity_text:
            retry = await run_retrieval(
                db,
                crawl_uuid,
                f"{question} {entity_text}",
                payload.limit,
                True,
            )
            if _covers(retry):
                retrieval = retry
                covered = True
            route = "both"

    evidence = _evidence(retrieval)
    return {
        "question": question,
        "crawl_id": crawl_id,
        "route": route,
        "named_entities": [
            {"text": e.get("text"), "label": e.get("label")} for e in entities
        ],
        "answered": covered,
        "verdict": "answered" if covered else "not_stated",
        "answer": _answer_text(retrieval, covered),
        "evidence": evidence,
        "retrieval_mode": retrieval.get("retrieval_mode"),
        "embeddings_available": retrieval.get("embeddings_available"),
        "reranked": retrieval.get("reranked"),
    }
