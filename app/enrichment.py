"""LLM enrichment on demand for the query layer (Stage 5).

When a retrieval pass does not cover the question, the LLM rewrites
the question into a short search query, and retrieval runs once more
with the rewritten query. The answer still comes only from the
retrieved chunks: the LLM rewrites the query, it never writes the
answer.

The gate is the same fixed coverage check as the ask endpoint: a
reranked top chunk covers the question when its cross-encoder score
is above the threshold (RERANK_RELEVANCE_THRESHOLD, code default
-4.0); in BM25-only mode any returned chunk counts. The
enrichment runs only when the first pass did not cover, at most once
per (sub-)question. There is no loop and no second rewrite.

Every failure falls back to the original result, so the ask never
fails because the enrichment failed:
- The LLM is not configured: no request is made, no enrichment.
- The LLM call fails: no enrichment.
- The reply is empty, is only one line that is the question again,
  or is longer than a short search query: no enrichment.
- The enriched retrieval still does not cover: the original result
  stands, and the verdict stays not_stated.
"""

from __future__ import annotations

import logging
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from app.api.routes.retrieval import run_retrieval
from app.ask_core import _covers
from app.config import settings
from app.llm_client import LLMClient, LLMError, get_llm_client

log = logging.getLogger("audit_crawler.enrichment")

# The rewrite token budget is ENRICHMENT_MAX_TOKENS in the settings,
# code default 512. The rewrite is a short search query, so it needs
# few tokens for the output. But the model is gpt-oss-20b, a reasoning
# model, and its reasoning tokens count toward max_tokens. At 128 the
# rewrite returned an empty message live four times in a row on 29 Dec
# 2026, while the decomposition call at 256 worked. The budget is 512,
# double the decomposition budget, so the model has ample room to
# reason and still produce the rewritten query.

# A rewritten query longer than this is not a short search query,
# so it is treated as unusable and no enrichment runs.
ENRICHED_QUERY_MAX_CHARS = 500

# The instruction given to the LLM for rewriting. It asks for the
# rewritten query only, so the reply can be used as a search query
# without guessing. The LLM reads the question and rephrases it; it
# never answers the question and never adds facts.
REWRITE_SYSTEM_PROMPT = (
    "You rewrite a question as a short search query, so a search can "
    "find the page that answers it. Use only words and concepts from "
    "the question. Do not answer the question. Do not add facts. "
    "Return only the rewritten query, one line, nothing else."
)


def _normalise(text: str) -> str:
    """Lowercased text with runs of whitespace collapsed to one space."""
    return " ".join((text or "").split()).lower()


def _clean_rewrite(reply: str, question: str) -> str | None:
    """A usable rewritten query from the LLM reply, or None.

    Takes the first non-empty line. Returns None when the reply is
    empty, when the rewritten query is the question again (re-running
    the same query would change nothing), or when it is longer than
    a short search query.
    """
    text = (reply or "").strip()
    if not text:
        return None
    first_line = ""
    for line in text.splitlines():
        if line.strip():
            first_line = line.strip()
            break
    if not first_line:
        return None
    if len(first_line) > ENRICHED_QUERY_MAX_CHARS:
        return None
    if _normalise(first_line) == _normalise(question):
        return None
    return first_line


async def rewrite_question(
    question: str, llm_client: LLMClient | None = None
) -> str | None:
    """Rewrite a question as a short search query with the LLM.

    Returns the rewritten query, or None when no usable rewrite is
    available: the LLM is not configured, the call fails, or the
    reply is empty, repeats the question, or is too long. The caller
    then keeps the original result; the ask never fails because the
    rewrite failed.
    """
    if not (question or "").strip():
        return None
    client = llm_client or get_llm_client()
    if not client.configured:
        log.warning(
            "[ENRICHMENT] LLM not configured, no enrichment for question."
        )
        return None
    try:
        reply = await client.complete(
            [
                {"role": "system", "content": REWRITE_SYSTEM_PROMPT},
                {"role": "user", "content": question},
            ],
            temperature=0.0,
            max_tokens=settings.ENRICHMENT_MAX_TOKENS,
        )
    except LLMError as exc:
        log.warning("[ENRICHMENT] LLM rewrite failed, no enrichment: %s", exc)
        return None
    rewritten = _clean_rewrite(reply, question)
    if rewritten is None:
        log.warning(
            "[ENRICHMENT] LLM reply was not a usable query, no enrichment."
        )
        return None
    log.info("[ENRICHMENT] Rewrote question for search.")
    return rewritten


async def try_enriched_retrieval(
    db: AsyncSession,
    crawl_uuid,
    question: str,
    limit: int,
    use_reranker: bool = True,
    llm_client: LLMClient | None = None,
) -> tuple[dict[str, Any] | None, str | None]:
    """One enriched retrieval pass, or (None, None) when it does not cover.

    Rewrites the question with the LLM and retrieves with the
    rewritten query. Returns the enriched retrieval and the rewritten
    query only when the enriched pass covers the question. Otherwise
    returns (None, None) and the caller keeps the original result.
    At most one rewrite and one extra retrieval per call.
    """
    enriched_query = await rewrite_question(question, llm_client)
    if enriched_query is None:
        return None, None
    retrieval = await run_retrieval(
        db, crawl_uuid, enriched_query, limit, use_reranker
    )
    if not _covers(retrieval):
        return None, None
    return retrieval, enriched_query
