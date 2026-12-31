"""Ask endpoint for the query layer (Phase 3).

POST /api/crawls/{crawl_id}/ask answers a natural-language question
about a crawled site from the retrieved chunks only, with source pages
and citations. The answer is the most relevant retrieved chunk, and
"The site does not say" is a valid answer when the retrieved evidence
does not cover the question. The single-question path makes no LLM
call, except for enrichment on demand (Stage 5): when the first
retrieval pass does not cover the question, the LLM rewrites it
into a short search query and retrieval runs once more with the
rewritten query. With multi_hop: true the LLM is used only to split the question
into sub-questions; it never writes the answer, which still comes
only from the retrieved chunks and the entity graph.

Routing is deterministic, NER plus rules, with a fallback to both.
A PERSON or ORG named entity in the question routes it local (the
question is about a specific entity). A question with no named entity
routes global (broad, about the site as a whole). When a local route
finds no covering evidence, the endpoint retries once with the entity
name appended to the query and the route becomes both.

The coverage gate is a fixed threshold: a reranked top chunk counts as
covering the question when its rerank score is above the threshold
(RERANK_RELEVANCE_THRESHOLD in the environment, code default -4.0,
measured live 29 Dec 2026). When the retriever is not reranking
(BM25-only mode), any returned chunk counts as covering, because BM25
only returns chunks that matched the query terms. This threshold is
fixed and explicit; it is not tuned per question.
"""

from __future__ import annotations

import logging
from typing import Any

from fastapi import APIRouter, Depends
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

from app import reason_codes
from app.api.deps import get_db
from app.api.routes.inspection import _require_crawl
from app.api.routes.retrieval import run_retrieval
from app.ask_core import (
    NOT_STATED_ANSWER,
    _answer_text,
    _covers,
    _evidence,
    _named_entities,
    _route_for,
)
from app.enrichment import site_name_for_crawl, try_enriched_retrieval
from app.multi_hop import run_multi_hop
from app.retrieval import DEFAULT_LIMIT, MAX_LIMIT
from app.tracing import current_trace_id, trace_span

log = logging.getLogger("audit_crawler.ask")

router = APIRouter()


class AskRequest(BaseModel):
    question: str = Field(..., min_length=1)
    limit: int = Field(DEFAULT_LIMIT, ge=1, le=MAX_LIMIT)
    multi_hop: bool = False


@router.post("/{crawl_id}/ask")
async def ask(
    crawl_id: str,
    payload: AskRequest,
    db: AsyncSession = Depends(get_db),
):
    crawl_uuid = await _require_crawl(db, crawl_id)
    question = payload.question

    # The site name is the crawl's target domain. It is looked up
    # once and passed to the multi-hop and enrichment paths, so a
    # rewrite may name the site to sharpen the search. The lookup
    # never fails the ask: when it returns None the rewrite behaves
    # as it does without a site name.
    site_name = await site_name_for_crawl(db, crawl_uuid)

    # One span for the ask layer, so the retrieval, enrichment and
    # multi-hop spans nest under it in the request trace.
    with trace_span(
        "ask", {"crawl_id": str(crawl_uuid), "multi_hop": payload.multi_hop}
    ):
        # Multi-hop path: bounded decomposition into at most 3 hops, each
        # with its own retrieval, coverage check and citations, plus a
        # graph hop for people or role sub-questions.
        if payload.multi_hop:
            return await run_multi_hop(
                db, crawl_uuid, question, payload.limit, True, site_name=site_name
            )
        return await _answer_single_hop(
            db, crawl_uuid, crawl_id, question, payload.limit, site_name
        )


async def _answer_single_hop(
    db: AsyncSession,
    crawl_uuid,
    crawl_id: str,
    question: str,
    limit: int,
    site_name: str | None,
) -> dict[str, Any]:
    """The single-question path: route, retrieve, enrich on demand."""
    entities = await _named_entities(question)
    route = _route_for(entities)

    retrieval = await run_retrieval(
        db, crawl_uuid, question, limit, True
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
                limit,
                True,
            )
            if _covers(retry):
                retrieval = retry
                covered = True
            route = "both"

    # Enrichment on demand (Stage 5): a route with no covering
    # evidence retries once with an LLM-rewritten query. The answer
    # still comes from the retrieved chunks only.
    enriched = False
    enriched_query = None
    if not covered:
        enriched_retrieval, enriched_query = await try_enriched_retrieval(
            db, crawl_uuid, question, limit, True, site_name=site_name
        )
        if enriched_retrieval is not None:
            retrieval = enriched_retrieval
            covered = True
            enriched = True

    evidence = _evidence(retrieval)
    # The reason the answer is the way it is, when something failed.
    # A request-time leg failure comes first, because it may have
    # changed the outcome; otherwise a not-stated answer is
    # not_covered. A configuration state (embedding_unconfigured) is
    # not propagated: the retrieval ran in its configured mode, and
    # the response already carries retrieval_mode and
    # embeddings_available. An answered response with no leg failure
    # carries no reason.
    ask_reason: dict[str, str] | None = None
    retrieval_reason = retrieval.get("reason")
    if reason_codes.is_leg_failure(retrieval_reason):
        ask_reason = retrieval_reason
    elif not covered:
        ask_reason = reason_codes.reason(
            reason_codes.NOT_COVERED,
            "No retrieved chunk scored above the coverage threshold.",
        )
    response: dict[str, Any] = {
        "question": question,
        "crawl_id": crawl_id,
        "trace_id": current_trace_id(),
        "route": route,
        "named_entities": [
            {"text": e.get("text"), "label": e.get("label")} for e in entities
        ],
        "answered": covered,
        "verdict": "answered" if covered else "not_stated",
        "answer": _answer_text(retrieval, covered),
        "evidence": evidence,
        "enriched": enriched,
        "enriched_query": enriched_query,
        "retrieval_mode": retrieval.get("retrieval_mode"),
        "embeddings_available": retrieval.get("embeddings_available"),
        "reranked": retrieval.get("reranked"),
    }
    if ask_reason is not None:
        response["reason"] = ask_reason
    return response
