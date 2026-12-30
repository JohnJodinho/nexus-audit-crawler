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

The rewrite may include the crawl's site name in the query. The
name is the crawl's target domain, a fact about the crawl being
asked about, not a fact the model invents: including it sharpens
the search so a broad question about the site scores against the
site's own pages. The answer still comes only from the retrieved
chunks; the site name never enters the answer.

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
import string
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.routes.retrieval import run_retrieval
from app.ask_core import _covers
from app.config import settings
from app.llm_client import LLMClient, LLMError, get_llm_client
from app.models.schema import Crawl
from app.tracing import trace_span

log = logging.getLogger("audit_crawler.enrichment")

# This logger is not wired through get_pipeline_logger, so its
# effective level is the root default (WARNING) and INFO records are
# dropped before they reach any handler. That hid the successful
# rewrites in Render logs: only the warnings were visible, so a
# rewrite that changed nothing left no trace. Attach a stderr
# handler at INFO and switch propagation off, so each record is
# emitted once, on stderr, where Render captures it.
if not log.handlers:
    _handler = logging.StreamHandler()
    _handler.setLevel(logging.INFO)
    log.addHandler(_handler)
log.setLevel(logging.INFO)
log.propagate = False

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
# without guessing. The LLM reads the question, pulls out the key
# nouns and concepts, drops the question words, and joins what is
# left into a short keyword query; it never answers the question and
# never adds facts. The old wording said "use only words and
# concepts from the question", which left the model nothing to work
# with on a broad question, so it echoed the question back instead
# of rewriting it.
REWRITE_SYSTEM_PROMPT = (
    "You rewrite a question as a short keyword search query, so a "
    "search can find the page that answers it. Pull out the key nouns "
    "and concepts, drop question words such as what, who, is, are, the, "
    "this and and, and join what is left with spaces. Do not answer "
    "the question. Do not add facts. Return only the rewritten query, "
    "one line, nothing else. Example: 'What is this business about?' "
    "becomes 'business mission purpose'."
)


def _rewrite_system_prompt(site_name: str | None) -> str:
    """The rewrite instruction, naming the site when one is known.

    The site name is a fact about the crawl being asked about, not
    something the model invents: it may include the name in the
    rewritten query to sharpen the search, and nothing else may be
    added. The answer still comes only from the retrieved chunks.
    Without a site name the prompt is REWRITE_SYSTEM_PROMPT
    unchanged.
    """
    name = (site_name or "").strip()
    if not name:
        return REWRITE_SYSTEM_PROMPT
    return (
        "You rewrite a question as a short keyword search query, so a "
        "search can find the page that answers it. Pull out the key nouns "
        "and concepts, drop question words such as what, who, is, are, the, "
        "this and and, and join what is left with spaces. Do not answer "
        "the question. Do not add facts. The site this question is "
        f"about is called {name}, and you may include that name in the "
        "rewritten query to sharpen the search. Return only the "
        "rewritten query, one line, nothing else. Example: 'What is "
        f"this business about?' becomes '{name} business mission "
        "purpose'."
    )


async def site_name_for_crawl(db: AsyncSession, crawl_uuid) -> str | None:
    """The site name for a crawl, or None when it cannot be read.

    The name is the crawl's target domain, with a leading www.
    stripped. The ask never fails because this lookup failed: any
    error returns None, and the rewrite then behaves as it does
    without a site name.
    """
    try:
        domain = (
            await db.execute(
                select(Crawl.target_domain).where(Crawl.id == crawl_uuid)
            )
        ).scalar_one_or_none()
    except Exception:  # noqa: BLE001 - a lookup failure must not fail the ask
        return None
    if not domain:
        return None
    name = str(domain).strip()
    if name.lower().startswith("www."):
        name = name[4:]
    return name or None


def _normalise(text: str) -> str:
    """Lowercased text with punctuation removed and whitespace collapsed.

    Punctuation is stripped so an echo that differs from the question
    only by a trailing question mark is still recognised as the
    question again.
    """
    no_punct = "".join(ch for ch in (text or "") if ch not in string.punctuation)
    return " ".join(no_punct.split()).lower()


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
    question: str,
    llm_client: LLMClient | None = None,
    site_name: str | None = None,
) -> str | None:
    """Rewrite a question as a short search query with the LLM.

    Returns the rewritten query, or None when no usable rewrite is
    available: the LLM is not configured, the call fails, or the
    reply is empty, repeats the question, or is too long. The caller
    then keeps the original result; the ask never fails because the
    rewrite failed. When a site name is given, the prompt says the
    model may include it in the query to sharpen the search; without
    one the rewrite behaves as before.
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
                {"role": "system", "content": _rewrite_system_prompt(site_name)},
                {"role": "user", "content": question},
            ],
            temperature=0.0,
            max_tokens=settings.ENRICHMENT_MAX_TOKENS,
            purpose="rewrite",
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
    log.info("[ENRICHMENT] Rewrote question for search: %s", rewritten)
    return rewritten


async def try_enriched_retrieval(
    db: AsyncSession,
    crawl_uuid,
    question: str,
    limit: int,
    use_reranker: bool = True,
    llm_client: LLMClient | None = None,
    site_name: str | None = None,
) -> tuple[dict[str, Any] | None, str | None]:
    """One enriched retrieval pass, or (None, None) when it does not cover.

    Rewrites the question with the LLM and retrieves with the
    rewritten query. Returns the enriched retrieval and the rewritten
    query only when the enriched pass covers the question. Otherwise
    returns (None, None) and the caller keeps the original result.
    At most one rewrite and one extra retrieval per call. When a
    site name is given it is passed to the rewrite, so the query may
    include the name of the site being asked about.
    """
    # One span for the enrichment layer, so the rewrite generation and
    # the second retrieval nest under it in the request trace.
    with trace_span("enrichment", {"crawl_id": str(crawl_uuid)}):
        enriched_query = await rewrite_question(question, llm_client, site_name)
        if enriched_query is None:
            return None, None
        retrieval = await run_retrieval(
            db, crawl_uuid, enriched_query, limit, use_reranker
        )
        if not _covers(retrieval):
            results = retrieval.get("results") or []
            top_score = results[0].get("rerank_score") if results else None
            log.info(
                "[ENRICHMENT] Enriched retrieval did not cover, keeping "
                "original result: query=%s top_score=%s",
                enriched_query,
                top_score,
            )
            return None, None
        return retrieval, enriched_query
