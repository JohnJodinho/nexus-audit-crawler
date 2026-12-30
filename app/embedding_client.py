"""Client for the embedding inference service (query layer Phase 2).

The service lives on a Hugging Face Space and serves BGE-base
(768-dim) embeddings, a cross-encoder reranker and spaCy NER behind
Bearer key auth. Contract, verified live 25 Dec 2026:

- POST /v1/embeddings, input_type "query" or "document", max 8 texts
  per request, max 2048 chars and 512 tokens per text. Over-limit
  input is rejected, not truncated, so the caps are enforced here
  before any request is sent.
- POST /v1/rerank, model "ms-marco-minilm-reranker-v1", query plus up
  to 50 documents, returns {"data": [{"index", "score"}]} in input
  order. There is no top_n in the request; the caller slices.
- POST /v1/ner, returns {"data": [{"text", "label", "start_char",
  "end_char"}]}. ORG spans can include a leading article ("the Zibeh
  Institute of Technology"); leading articles are stripped when clean
  names are stored.

Retries cover 503/504 only, plus 429 rate limiting: the service allows
60 requests a minute per key, and a burst (for example the backfill's
chunk-by-chunk retry) is answered with 429, so the client waits out the
limit window instead of crashing the caller. A 401 is a loud failure:
the key is wrong or missing, and retrying cannot fix it.
"""

from __future__ import annotations

import asyncio
import logging
import os
import re
import ssl
import time
from typing import Any

import httpx

from app.config import settings

log = logging.getLogger("audit_crawler.embedding")

EMBEDDING_DIMENSIONS = 768
EMBEDDING_MODEL = "bge-base-768-v1"
RERANK_MODEL = "ms-marco-minilm-reranker-v1"
NER_MODEL = "spacy-en-core-web-sm-v1"
EMBEDDING_MAX_BATCH = 8
EMBEDDING_MAX_CHARS = 2048
EMBEDDING_MAX_TOKENS = 512
RERANK_MAX_CANDIDATES = 50
RERANK_MAX_CHARS = 1200
RETRY_STATUSES = (503, 504)
MAX_RETRIES = 3

# Recorded trace inputs are truncated so one generation stays small:
# a batch holds up to 8 texts of up to 2048 chars, and a rerank call
# up to 50 candidates of up to 1200 chars. The full text is never
# needed to explain the call; the truncated text plus the counts in
# metadata say what was sent.
TRACE_TEXT_MAX_CHARS = 500
TRACE_CANDIDATE_MAX_CHARS = 200

_LEADING_ARTICLE_RE = re.compile(r"^(?:the|a|an)\s+", re.IGNORECASE)


class EmbeddingError(RuntimeError):
    """The embedding service returned an error or bad payload."""


class EmbeddingAuthError(EmbeddingError):
    """The embedding service rejected the key (401). Fix the key."""


def strip_leading_article(name: str) -> str:
    """Strip a leading article from an entity name for clean storage."""
    return _LEADING_ARTICLE_RE.sub("", name.strip())


def embedding_configured() -> bool:
    """True when the service URL and key are both set."""
    return bool(settings.EMBEDDING_API_URL and settings.EMBEDDING_API_KEY)


def _check_text_limits(text: str) -> None:
    if len(text) > EMBEDDING_MAX_CHARS:
        raise ValueError(
            f"Embedding input is {len(text)} chars, over the "
            f"{EMBEDDING_MAX_CHARS} char limit."
        )
    if len(text) // 4 > EMBEDDING_MAX_TOKENS:
        raise ValueError(
            f"Embedding input is about {len(text) // 4} tokens, over the "
            f"{EMBEDDING_MAX_TOKENS} token limit."
        )


def _record_model_call(
    name: str,
    model: str,
    input: Any,
    output: Any,
    started: float,
    status: str = "ok",
    reason: str | None = None,
    metadata: dict[str, Any] | None = None,
) -> None:
    """Record one embedding, rerank or NER call as a Langfuse generation.

    Mirrors the LLM client: the model, the inputs and outputs, the
    latency and the status, under the request trace id. The service
    returns no token usage, so usage is None and the counts live in
    metadata. Recording never raises and never changes the result:
    record_generation is a no-op when tracing is off and swallows
    its own failures. Vectors are never recorded: the output carries
    the count and the dimensions, not the floats.
    """
    from app.tracing import record_generation

    record_generation(
        name=name,
        model=model,
        input=input,
        output=output,
        usage=None,
        latency_s=time.monotonic() - started,
        status=status,
        reason=reason,
        metadata=metadata,
    )


class EmbeddingClient:
    """Async client for the embedding, rerank and NER endpoints."""

    def __init__(
        self,
        base_url: str | None = None,
        api_key: str | None = None,
        http_client: httpx.AsyncClient | None = None,
        timeout_s: float = 30.0,
    ) -> None:
        self.base_url = (base_url or settings.EMBEDDING_API_URL).rstrip("/")
        self.api_key = api_key if api_key is not None else settings.EMBEDDING_API_KEY
        self._client = http_client
        self._timeout_s = timeout_s

    def _headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self.api_key}"}

    async def _post(self, path: str, payload: dict[str, Any]) -> dict[str, Any]:
        if not self.base_url or not self.api_key:
            raise EmbeddingError(
                "Embedding service is not configured: set "
                "EMBEDDING_API_URL and EMBEDDING_API_KEY."
            )
        # The proxy is taken from the environment explicitly instead of
        # trusting it: httpx chokes on this VM's NO_PROXY list (IPv6
        # literals) when trust_env is on, and a direct connection is
        # blocked at the network level, so the egress proxy is required
        # here. Where no proxy is set (Render), this connects directly.
        # The TLS context is the default one, so it honours SSL_CERT_FILE
        # (the VM egress CA bundle) instead of httpx's bundled certifi
        # store, which does not contain the egress CA.
        proxy = os.environ.get("HTTPS_PROXY") or os.environ.get("HTTP_PROXY")
        client = self._client or httpx.AsyncClient(
            timeout=self._timeout_s,
            trust_env=False,
            proxy=proxy or None,
            verify=ssl.create_default_context(),
        )
        close = self._client is None
        try:
            last_exc: Exception | None = None
            for attempt in range(MAX_RETRIES + 1):
                try:
                    response = await client.post(
                        f"{self.base_url}{path}",
                        json=payload,
                        headers=self._headers(),
                    )
                except httpx.HTTPError as exc:
                    last_exc = exc
                    if attempt < MAX_RETRIES:
                        await asyncio.sleep(2**attempt)
                        continue
                    raise EmbeddingError(
                        f"Embedding request to {path} failed: {exc}"
                    ) from exc
                if response.status_code == 401:
                    raise EmbeddingAuthError(
                        "Embedding service rejected the API key (401). "
                        "Check EMBEDDING_API_KEY."
                    )
                if response.status_code in RETRY_STATUSES and attempt < MAX_RETRIES:
                    await asyncio.sleep(2**attempt)
                    continue
                if response.status_code == 429 and attempt < MAX_RETRIES:
                    # Rate limited: wait out the window (the service's
                    # Retry-After when it sends one, else 60 seconds,
                    # the length of its per-minute window) and retry.
                    retry_after = response.headers.get("retry-after")
                    try:
                        wait = float(retry_after) if retry_after else 60.0
                    except ValueError:
                        wait = 60.0
                    await asyncio.sleep(wait)
                    continue
                if response.status_code >= 400:
                    raise EmbeddingError(
                        f"Embedding service returned {response.status_code} "
                        f"for {path}: {response.text[:200]}"
                    )
                return response.json()
            raise EmbeddingError(
                f"Embedding request to {path} failed: {last_exc}"
            )
        finally:
            if close:
                await client.aclose()

    async def embed_texts(
        self, texts: list[str], input_type: str = "document"
    ) -> list[list[float]]:
        """Embed texts in batches of at most 8, in input order."""
        if input_type not in ("query", "document"):
            raise ValueError('input_type must be "query" or "document".')
        for text in texts:
            _check_text_limits(text)
        vectors: list[list[float]] = []
        for start in range(0, len(texts), EMBEDDING_MAX_BATCH):
            batch = texts[start : start + EMBEDDING_MAX_BATCH]
            started = time.monotonic()
            trace_input = {
                "input_type": input_type,
                "texts": [text[:TRACE_TEXT_MAX_CHARS] for text in batch],
            }
            trace_meta = {
                "batch_size": len(batch),
                "total_chars": sum(len(text) for text in batch),
            }
            try:
                data = await self._post(
                    "/v1/embeddings",
                    {
                        "input": batch,
                        "model": EMBEDDING_MODEL,
                        "input_type": input_type,
                    },
                )
                items = data.get("data") or []
                if len(items) != len(batch):
                    raise EmbeddingError(
                        f"Embedding service returned {len(items)} vectors "
                        f"for {len(batch)} texts."
                    )
                for item in items:
                    vector = item.get("embedding")
                    if not isinstance(vector, list) or len(vector) != EMBEDDING_DIMENSIONS:
                        raise EmbeddingError(
                            "Embedding service returned a vector that is not "
                            f"{EMBEDDING_DIMENSIONS}-dim."
                        )
                    vectors.append([float(v) for v in vector])
            except EmbeddingError as exc:
                from app import reason_codes

                _record_model_call(
                    "embedding.embed",
                    EMBEDDING_MODEL,
                    trace_input,
                    None,
                    started,
                    status="error",
                    reason=reason_codes.EMBEDDING_ERROR,
                    metadata=trace_meta,
                )
                raise
            _record_model_call(
                "embedding.embed",
                EMBEDDING_MODEL,
                trace_input,
                {"vectors": len(items), "dimensions": EMBEDDING_DIMENSIONS},
                started,
                metadata=trace_meta,
            )
        return vectors

    async def embed_documents(self, texts: list[str]) -> list[list[float]]:
        return await self.embed_texts(texts, input_type="document")

    async def embed_query(self, text: str) -> list[float]:
        vectors = await self.embed_texts([text], input_type="query")
        return vectors[0]

    async def rerank(
        self, query: str, candidates: list[str], top_n: int | None = None
    ) -> list[dict[str, Any]]:
        """Rerank up to 50 candidates, best first.

        Each candidate is truncated to RERANK_MAX_CHARS before it is
        sent, because the reranker rejects a request when any
        query-plus-document pair is over its 512-token limit, and a
        chunk at the 512-token chunking limit plus the query is over
        it. Only the rerank input is truncated; the stored chunk text
        is unchanged. Returns a list of {"index": candidate index,
        "score": float} sorted by score descending, cut to top_n
        when given.
        """
        if not candidates:
            return []
        if len(candidates) > RERANK_MAX_CANDIDATES:
            raise ValueError(
                f"Reranker takes at most {RERANK_MAX_CANDIDATES} candidates, "
                f"got {len(candidates)}."
            )
        truncated = [text[:RERANK_MAX_CHARS] for text in candidates]
        started = time.monotonic()
        trace_input = {
            "query": query,
            "candidate_count": len(truncated),
            "candidates": [
                text[:TRACE_CANDIDATE_MAX_CHARS] for text in truncated
            ],
        }
        try:
            data = await self._post(
                "/v1/rerank",
                {
                    "model": RERANK_MODEL,
                    "query": query,
                    "documents": truncated,
                },
            )
        except EmbeddingError as exc:
            from app import reason_codes

            code = reason_codes.EMBEDDING_ERROR
            if "too_many_tokens" in str(exc):
                code = reason_codes.RERANKER_TOO_MANY_TOKENS
            _record_model_call(
                "rerank.rerank",
                RERANK_MODEL,
                trace_input,
                None,
                started,
                status="error",
                reason=code,
                metadata={"candidate_count": len(truncated)},
            )
            raise
        results = data.get("data") or []
        scored = [
            {"index": int(item["index"]), "score": float(item["score"])}
            for item in results
            if "index" in item and "score" in item
        ]
        scored.sort(key=lambda item: item["score"], reverse=True)
        if top_n is not None:
            scored = scored[:top_n]
        _record_model_call(
            "rerank.rerank",
            RERANK_MODEL,
            trace_input,
            scored,
            started,
            metadata={"candidate_count": len(truncated)},
        )
        return scored

    async def extract_names(self, text: str) -> list[dict[str, Any]]:
        """Return PERSON/ORG spans with leading articles stripped."""
        started = time.monotonic()
        trace_input = text[:TRACE_TEXT_MAX_CHARS]
        try:
            data = await self._post("/v1/ner", {"text": text})
        except EmbeddingError as exc:
            from app import reason_codes

            _record_model_call(
                "ner.extract",
                NER_MODEL,
                trace_input,
                None,
                started,
                status="error",
                reason=reason_codes.EMBEDDING_ERROR,
                metadata={"text_chars": len(text)},
            )
            raise
        entities = data.get("data") or []
        names = []
        for entity in entities:
            label = entity.get("label") or entity.get("type")
            if label not in ("PERSON", "ORG"):
                continue
            name = strip_leading_article(str(entity.get("text", "")))
            if not name:
                continue
            names.append(
                {
                    "text": name,
                    "label": label,
                    "start": entity.get("start_char"),
                    "end": entity.get("end_char"),
                }
            )
        _record_model_call(
            "ner.extract",
            NER_MODEL,
            trace_input,
            names,
            started,
            metadata={"text_chars": len(text)},
        )
        return names


def get_embedding_client(
    http_client: httpx.AsyncClient | None = None,
) -> EmbeddingClient:
    """Build a client from settings (URL and key from the environment)."""
    return EmbeddingClient(http_client=http_client)


# ---------------------------------------------------------------------------
# Per-chunk embedding fallback (shared by the backfill and the embed worker)
# ---------------------------------------------------------------------------

#: Character lengths to retry an over-long chunk from, longest first.
#: The service limit is 2048 chars / 512 tokens, but a chunk at the
#: chunker's 512-token estimate can still be over the service's own
#: token count, so truncation has to go well under the char limit.
EMBED_TRUNCATION_LIMITS = (1600, 1200, 800)


async def embed_one_chunk_with_fallback(
    embed_client: EmbeddingClient,
    text: str,
    call_embed=None,
) -> list[float] | None:
    """Embed one chunk, truncating only when the service says too long.

    ``call_embed`` is the function used for each service request; it
    defaults to the client's ``embed_documents``. The embed worker
    passes a budgeted wrapper so every request (including every
    fallback request) takes a token from the global rate bucket first.

    Returns None when every truncation is still rejected; other errors
    (auth, service down) are raised, never silently swallowed.
    """
    call = call_embed or embed_client.embed_documents
    try:
        return (await call([text]))[0]
    except Exception as exc:  # noqa: BLE001 - only the too-long case is retried
        if "too_many_tokens" not in str(exc):
            raise
    for limit in EMBED_TRUNCATION_LIMITS:
        try:
            return (await call([text[:limit]]))[0]
        except Exception as exc:  # noqa: BLE001 - only the too-long case is retried
            if "too_many_tokens" not in str(exc):
                raise
    return None


async def embed_chunks_with_fallback(
    embed_client: EmbeddingClient,
    chunks,
    call_embed=None,
) -> list[list[float] | None]:
    """Embed a page's chunks one at a time.

    The page-level call fails as a whole when one chunk is too long,
    so a single over-long chunk must not lose the page's other chunks.
    Only the embedded text is truncated; the stored chunk text is
    unchanged. A chunk that stays too long after every truncation is
    returned as None and stays unembedded, never fatal to its page.
    """
    vectors: list[list[float] | None] = []
    for chunk in chunks:
        vectors.append(
            await embed_one_chunk_with_fallback(embed_client, chunk.text, call_embed)
        )
    return vectors
