"""Structured reason codes for failures (Stage 2, observability).

Every failure carries a reason code, not a bare message, so a
failure is explainable at every level from the UI to the backend:
the API response carries the code and the trace id, the trace
shows the layer where it failed, and the console shows both. A
code is a short stable string; the detail is human-readable and
may change. Codes are never invented per call site: every code
used anywhere in the backend is listed here.
"""

from __future__ import annotations

from typing import Any

# The request succeeded.
OK = "ok"

# The LLM is not configured (no Groq key), so the LLM path fell
# back to single-hop.
LLM_UNCONFIGURED = "llm_unconfigured"

# Both LLM models returned 429 (rate limited). Carries the
# retry-after when the provider sent one.
RATE_LIMITED = "rate_limited"

# The LLM call failed for another reason (transport, timeout, a
# 5xx after retries, an empty reply, an unusable reply).
LLM_ERROR = "llm_error"

# The LLM rejected the key (401). Fix GROQ_API_KEY.
LLM_AUTH_ERROR = "llm_auth_error"

# The LLM model was not found (404) on both the primary and the
# fallback model.
LLM_MODEL_NOT_FOUND = "llm_model_not_found"

# The reranker rejected the request (400 too_many_tokens), so
# retrieval kept the fused order without reranking.
RERANKER_TOO_MANY_TOKENS = "reranker_too_many_tokens"

# The embedding service failed (auth, service down, a bad
# payload). Retrieval fell back to BM25 only.
EMBEDDING_ERROR = "embedding_error"

# The embedding service is not configured (no URL or key), so
# retrieval ran BM25 only and NER is off.
EMBEDDING_UNCONFIGURED = "embedding_unconfigured"

# The graph hop failed (database error, bad query). The hop fell
# back to its retrieval evidence only.
GRAPH_HOP_FAILED = "graph_hop_failed"

# The retrieved chunks do not cover the question, so the answer is
# "The site does not say".
NOT_COVERED = "not_covered"

# The enrichment rewrite failed or its retrieval did not cover, so
# the original result stands.
ENRICHMENT_FAILED = "enrichment_failed"

# Retrieval itself failed (database error). No evidence was
# returned.
RETRIEVAL_FAILED = "retrieval_failed"

# The crawl does not exist.
CRAWL_NOT_FOUND = "crawl_not_found"

# A failure with no more specific code. A last resort, never the
# first choice.
UNKNOWN_ERROR = "unknown_error"


def reason(code: str, detail: str | None = None) -> dict[str, str]:
    """A reason dict: the code plus an optional human-readable detail."""
    out: dict[str, str] = {"code": code}
    if detail:
        out["detail"] = detail
    return out


# Codes for legs that failed at request time. A retrieval reason with
# one of these codes is propagated to the ask response, because the
# failure may have changed the answer. A reason for a configuration
# state (embedding_unconfigured) is not propagated: the retrieval ran
# in its configured mode, and the ask already carries retrieval_mode
# and embeddings_available, so there is nothing to explain.
LEG_FAILURE_CODES: frozenset[str] = frozenset(
    {EMBEDDING_ERROR, RERANKER_TOO_MANY_TOKENS}
)


def is_leg_failure(reason_dict: dict[str, Any] | None) -> bool:
    """True when a reason dict names a request-time leg failure."""
    if not isinstance(reason_dict, dict):
        return False
    return reason_dict.get("code") in LEG_FAILURE_CODES


def for_embedding_error(exc: Exception) -> str:
    """Reason code for a failed embedding or rerank call.

    A reranker rejection naming too_many_tokens is its own code;
    every other embedding service failure is embedding_error.
    """
    if "too_many_tokens" in str(exc):
        return RERANKER_TOO_MANY_TOKENS
    return EMBEDDING_ERROR


def for_llm_status(status: dict[str, Any] | None) -> dict[str, str] | None:
    """Reason for an LLM client status, or None when the LLM is fine.

    Maps the last_llm_status shape (a status string, plus a
    retry-after or a free-text reason) to a structured reason dict.
    A model-not-found failure leaves the status stale, because
    complete() raises without marking it, so it is not mapped here.
    """
    if not isinstance(status, dict):
        return None
    state = status.get("status")
    if state == "rate_limited":
        detail = None
        retry_after = status.get("retry_after")
        if retry_after is not None:
            detail = f"Both models rate limited, retry after {retry_after}s."
        return reason(RATE_LIMITED, detail)
    if state == "unconfigured":
        return reason(
            LLM_UNCONFIGURED,
            "No Groq key is set, so the LLM path fell back to single-hop.",
        )
    if state == "error":
        detail = status.get("reason")
        return reason(
            LLM_ERROR, detail if isinstance(detail, str) else None
        )
    return None
