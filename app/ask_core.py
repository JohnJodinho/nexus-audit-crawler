"""Shared ask helpers for the query layer.

The ask endpoint (Phase 3) and multi-hop reasoning both route a
question with NER plus rules, check whether the retrieved chunks
cover it, and build an answer from the retrieved evidence only.
These helpers live here so both can use them without a circular
import: ask.py imports run_multi_hop from app.multi_hop, and
multi_hop imports these helpers from here.

The coverage gate is a fixed threshold: a reranked top chunk counts
as covering the question when its rerank score is above the
threshold. When the retriever is not reranking (BM25-only mode), any
returned chunk counts as covering, because BM25 only returns chunks
that matched the query terms. The threshold is fixed and explicit; it
is not tuned per question. It is RERANK_RELEVANCE_THRESHOLD in the
environment, with a code default of -4.0, measured live 29 Dec 2026
from the golden 10 (answered, lowest top score 2.50) and 8
unanswered questions (highest top score -10.24).
"""

from __future__ import annotations

import logging
from typing import Any

from app.config import settings
from app.embedding_client import (
    EmbeddingError,
    embedding_configured,
    get_embedding_client,
)

log = logging.getLogger("audit_crawler.ask_core")

NOT_STATED_ANSWER = "The site does not say."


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
        return top_score is not None and top_score > settings.RERANK_RELEVANCE_THRESHOLD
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
