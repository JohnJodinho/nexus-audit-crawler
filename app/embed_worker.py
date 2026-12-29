"""
app/embed_worker.py
===================
Automatic embedding consumer (auto-embed step).

The persistence worker writes search text and chunks at persist time
but never computes embeddings, so a new crawl leaves every chunk with
a NULL embedding until someone runs the backfill. This worker closes
that gap: after the persistence worker commits a page, it enqueues one
small job per page on ``crawl:{crawl_id}:stream:embed_tasks`` and this
consumer embeds the page's chunks and stores the vectors.

One consumer task runs per active crawl, in the same API process as
the persistence manager. A crawl still counts as finished before its
embeddings land (decided 28 Dec 2026), so an embedding-service outage
never stalls the finished state; the consolidation report shows how
many pages are still awaiting vectors instead.

Rate limiting: one token per embedding-service request, including
every per-chunk fallback request, from a global Redis bucket
(``embed:rate:minute``) capped at 45 requests a minute, leaving 15 a
minute of headroom under the service 60 requests a minute limit for
live retrieval, which does not take tokens.

Failure handling: a persist never fails because embedding failed. A
transient failure is retried in stream up to EMBED_MAX_ATTEMPTS (3 by
default) with backoff, then the job moves to the embed dead letter
stream and an ERROR event is emitted. A chunk that stays too long
after every truncation stays NULL and is reported, never fatal to its
page. The scheduled backfill is the safety net: it queries Postgres
for NULL embeddings, so it picks up any page whatever happened to
its job.
"""

from __future__ import annotations

import asyncio
import logging
from types import SimpleNamespace
from typing import Any, Dict, Optional

import redis.asyncio as aioredis
from sqlalchemy import select, update

from app.api.deps import resolve_crawl_uuid
from app.chunking import CHUNKER_VERSION
from app.config import settings
from app.db.engine import get_sessionmaker
from app.embedding_client import (
    EMBEDDING_MAX_BATCH,
    EmbeddingClient,
    EmbeddingError,
    embed_chunks_with_fallback,
    get_embedding_client,
)
from app.graph_entities import extract_page_entities
from app.models.schema import Page, PageChunk
from app.observability import emit_event
from app.redis_client import (
    acquire_embed_token,
    create_redis_pool,
    embed_consumer_group_name,
    embed_dlq_key,
    embed_tasks_key,
    ensure_embed_consumer_group,
)

log = logging.getLogger("audit_crawler.embed")

_BATCH_SIZE: int = 10
_BLOCK_MS: int = 2_000
# How long the worker waits for a rate-bucket token before giving up
# on one request and letting the message retry: 12 waits of 5 seconds
# covers one 60 second bucket window.
_EMBED_TOKEN_WAIT_ATTEMPTS: int = 12
_EMBED_TOKEN_WAIT_S: float = 5.0


async def _take_embed_token(redis: aioredis.Redis) -> None:
    """Take one token from the global embed bucket, waiting out the window.

    Raises EmbeddingError when the bucket stays exhausted after the
    wait, so the message is retried in stream instead of being lost.
    """
    limit = settings.EMBED_RATE_LIMIT_PER_MINUTE
    for _ in range(_EMBED_TOKEN_WAIT_ATTEMPTS):
        if await acquire_embed_token(redis, limit):
            return
        await asyncio.sleep(_EMBED_TOKEN_WAIT_S)
    raise EmbeddingError(
        "Embed rate budget exhausted after waiting for a token."
    )


async def _budgeted_embed(
    redis: aioredis.Redis,
    embed_client: EmbeddingClient,
    texts: list[str],
) -> list[list[float]]:
    """Embed one batch, taking a token from the bucket first.

    ``texts`` must already be at most EMBEDDING_MAX_BATCH long, so one
    call is exactly one service request and takes exactly one token.
    """
    await _take_embed_token(redis)
    return await embed_client.embed_documents(texts)


async def _embed_chunk_texts(
    redis: aioredis.Redis,
    embed_client: EmbeddingClient,
    chunks: list[SimpleNamespace],
) -> dict[int, list[float] | None]:
    """Embed chunk texts, one token per service request.

    Page-level first, in batches of 8. When the service rejects the
    page call as too long, fall back to one chunk at a time (with
    truncation), so a single over-long chunk does not lose the page.
    Returns {chunk id: vector or None}. A None vector means the chunk
    stayed too long after every truncation and stays unembedded.
    """
    async def call_embed(texts: list[str]) -> list[list[float]]:
        return await _budgeted_embed(redis, embed_client, texts)

    try:
        vectors: list[list[float]] = []
        for start in range(0, len(chunks), EMBEDDING_MAX_BATCH):
            batch = chunks[start : start + EMBEDDING_MAX_BATCH]
            vectors.extend(
                await call_embed([chunk.text for chunk in batch])
            )
        return {chunk.id: vector for chunk, vector in zip(chunks, vectors)}
    except Exception as exc:  # noqa: BLE001 - only the too-long case falls back
        if "too_many_tokens" not in str(exc):
            raise
        log.info(
            "[EMBED] Page-level embed failed (%s); retrying chunk by chunk.",
            exc,
        )
        fallback = await embed_chunks_with_fallback(
            embed_client, chunks, call_embed=call_embed
        )
        return {chunk.id: vector for chunk, vector in zip(chunks, fallback)}


async def embed_page_chunks(
    session_factory,
    crawl_id: str,
    canonical_url: str,
    redis: aioredis.Redis,
    embed_client: EmbeddingClient,
) -> str:
    """Embed one page's unembedded chunks and store the vectors.

    Returns "embedded" when every unembedded chunk got a vector,
    "skipped" when the page has no chunks, every chunk is already
    embedded, the page is not persisted yet, or the page was re-crawled
    under the job (zero rows updated), and "partial" when some chunks
    stayed too long after every truncation and are left unembedded.
    """
    crawl_uuid = resolve_crawl_uuid(crawl_id)
    async with session_factory() as session:
        page = (
            await session.execute(
                select(Page).where(
                    Page.crawl_id == crawl_uuid,
                    Page.canonical_url == canonical_url,
                )
            )
        ).scalar_one_or_none()
        if page is None:
            return "skipped"
        rows = (
            await session.execute(
                select(PageChunk)
                .where(
                    PageChunk.page_id == page.id,
                    PageChunk.chunker_version == CHUNKER_VERSION,
                )
                .order_by(PageChunk.chunk_index)
            )
        ).scalars().all()
        # Plain data only, so nothing is read from detached rows later.
        chunks = [
            SimpleNamespace(id=row.id, text=row.text)
            for row in rows
            if row.embedding is None
        ]
    if not chunks:
        return "skipped"

    vectors = await _embed_chunk_texts(redis, embed_client, chunks)
    to_write = {
        chunk_id: vector for chunk_id, vector in vectors.items() if vector is not None
    }
    if not to_write:
        log.warning(
            "[EMBED] Page %s: %d chunk(s) stayed too long after every "
            "truncation and are left unembedded.",
            canonical_url,
            len(chunks),
        )
        return "partial"

    updated = 0
    async with session_factory() as session:
        async with session.begin():
            for chunk_id, vector in to_write.items():
                result = await session.execute(
                    update(PageChunk)
                    .where(PageChunk.id == chunk_id)
                    .values(embedding=vector)
                )
                updated += result.rowcount or 0
    if updated == 0:
        # The page was re-crawled under this job: its old chunks were
        # replaced, so the ids no longer exist. The new chunks get their
        # own job from the re-crawl persist.
        log.info(
            "[EMBED] Page %s: no chunk rows updated; page was re-crawled.",
            canonical_url,
        )
        return "skipped"
    if len(to_write) < len(chunks):
        log.warning(
            "[EMBED] Page %s: %d of %d chunk(s) embedded; the rest stayed "
            "too long and are left unembedded.",
            canonical_url,
            len(to_write),
            len(chunks),
        )
        return "partial"
    log.info(
        "[EMBED] Page %s: embedded %d chunk(s).",
        canonical_url,
        len(to_write),
    )
    return "embedded"


async def _reclaim_embed_pending(
    redis: aioredis.Redis,
    crawl_id: str,
    worker_id: str,
) -> None:
    """Reclaim this consumer's pending entries idle past PEL_TIMEOUT_MS.

    Mirrors the janitor reclaim: entries are claimed, re-published to
    the stream so they return to the ">" delivery path, and the old PEL
    entries are acknowledged. The janitor only watches the tasks
    stream, so the embed consumer reclaims its own stream on start.
    """
    stream = embed_tasks_key(crawl_id)
    group = embed_consumer_group_name(crawl_id)
    try:
        pending: list = await redis.xpending_range(
            name=stream,
            groupname=group,
            min="-",
            max="+",
            count=100,
        )
    except aioredis.ResponseError as exc:
        if "NOGROUP" in str(exc):
            return
        log.error("[EMBED] PEL scan failed for crawl %s: %s", crawl_id, exc)
        return
    if not pending:
        return
    stale_ids = [
        entry.get("message_id", "")
        for entry in pending
        if entry.get("time_since_delivered", 0) >= settings.PEL_TIMEOUT_MS
    ]
    if not stale_ids:
        return
    try:
        claimed = await redis.xclaim(
            name=stream,
            groupname=group,
            consumername=worker_id,
            min_idle_time=settings.PEL_TIMEOUT_MS,
            message_ids=stale_ids,
        )
    except aioredis.ResponseError as exc:
        log.error("[EMBED] XCLAIM failed for crawl %s: %s", crawl_id, exc)
        return
    for message in claimed:
        message_id = message[0]
        fields: dict = message[1] if len(message) > 1 else {}
        try:
            await redis.xadd(stream, {k: str(v) for k, v in fields.items()})
            await redis.xack(stream, group, message_id)
        except Exception as exc:  # noqa: BLE001 - one stale entry must not stop the reclaim
            log.error(
                "[EMBED] Re-publish failed for %s: %s", message_id, exc
            )
    log.info(
        "[EMBED] Reclaimed %d stale embed job(s) for crawl %s.",
        len(claimed),
        crawl_id,
    )


async def _embed_group_drained(redis: aioredis.Redis, crawl_id: str) -> bool:
    """True when the embed consumer group has nothing left to do."""
    stream = embed_tasks_key(crawl_id)
    group = embed_consumer_group_name(crawl_id)
    try:
        groups = await redis.xinfo_groups(stream)
    except Exception:
        groups = None
    if groups:
        try:
            for item in groups:
                if isinstance(item, dict) and item.get("name") == group:
                    return item.get("pending", 0) == 0 and item.get("lag", 0) == 0
        except Exception:
            return False
    try:
        return await redis.xlen(stream) == 0
    except Exception:
        return True


async def _process_embed_message(
    redis: aioredis.Redis,
    session_factory,
    crawl_id: str,
    group: str,
    stream: str,
    message_id: str,
    fields: Dict[str, Any],
    embed_client: EmbeddingClient,
) -> None:
    """Process one embed job: embed, retry in stream, or dead-letter it.

    A successful embed (or a skip) acknowledges the message. A
    transient failure re-adds the job with an incremented attempt count
    after a short backoff, up to EMBED_MAX_ATTEMPTS; after that the job
    moves to the embed dead letter stream and an ERROR event is
    emitted. The original message is acknowledged in both cases so it
    never lingers in the pending list.
    """
    canonical_url = str(fields.get("canonical_url", ""))
    try:
        attempts = int(fields.get("attempts", "0") or 0)
    except (TypeError, ValueError):
        attempts = 0
    try:
        outcome = await embed_page_chunks(
            session_factory, crawl_id, canonical_url, redis, embed_client
        )
        log.debug(
            "[EMBED] Job %s for %s: %s.", message_id, canonical_url, outcome
        )
        # Stage 4 entity nodes: after a page is embedded, extract its
        # entities best effort (one NER request, one rate token). This
        # never fails the embed job: extraction returns a status dict
        # instead of raising, and a failure here is logged and left
        # for the backfill safety net.
        try:
            entity_result = await extract_page_entities(
                session_factory,
                crawl_id,
                canonical_url,
                embed_client,
                acquire_token=lambda: _take_embed_token(redis),
            )
            log.debug(
                "[EMBED] Entity extraction for %s: %s.",
                canonical_url,
                entity_result.get("status"),
            )
        except Exception as entity_exc:  # noqa: BLE001 - entity extraction must never fail the embed job
            log.warning(
                "[EMBED] Entity extraction failed for %s: %s",
                canonical_url,
                entity_exc,
            )
        await redis.xack(stream, group, message_id)
        return
    except Exception as exc:  # noqa: BLE001 - a failed job must be retried or dead-lettered, never crash the loop
        error_class = type(exc).__name__
        log.warning(
            "[EMBED] Job %s for %s failed (attempt %d): %s",
            message_id,
            canonical_url,
            attempts + 1,
            exc,
        )
        if attempts + 1 >= settings.EMBED_MAX_ATTEMPTS:
            try:
                await redis.xadd(
                    embed_dlq_key(crawl_id),
                    {
                        "crawl_id": crawl_id,
                        "canonical_url": canonical_url,
                        "attempts": str(attempts + 1),
                        "error_class": error_class,
                        "error": str(exc)[:500],
                    },
                )
            except Exception as dlq_exc:  # noqa: BLE001 - the DLQ write must not mask the original failure
                log.error("[EMBED] DLQ write failed for %s: %s", canonical_url, dlq_exc)
            emit_event(
                "ERROR", "embed", "embed_failed",
                f"Embedding failed for {canonical_url} after {attempts + 1} attempts.",
                details={
                    "crawl_id": crawl_id,
                    "canonical_url": canonical_url,
                    "error_class": error_class,
                    "attempts": attempts + 1,
                },
            )
            await redis.xack(stream, group, message_id)
            return
        # Retry in stream: sleep a short backoff, then re-add the job
        # with an incremented attempt count and acknowledge the original.
        backoff_s = min(2**attempts, 30)
        await asyncio.sleep(backoff_s)
        try:
            await redis.xadd(
                stream,
                {
                    "crawl_id": crawl_id,
                    "canonical_url": canonical_url,
                    "attempts": str(attempts + 1),
                },
            )
        except Exception as requeue_exc:  # noqa: BLE001 - the original must still be acknowledged
            log.error(
                "[EMBED] Re-queue failed for %s: %s", canonical_url, requeue_exc
            )
        await redis.xack(stream, group, message_id)


async def embed_loop(
    redis: aioredis.Redis,
    crawl_id: str,
    worker_id: str = "embed-0",
    session_factory=None,
    embed_client: EmbeddingClient | None = None,
    auto_exit_on_drain: bool = True,
) -> None:
    """
    Continuous embedding loop consuming the crawl's embed stream.

    Modelled on ``persistence_loop``: XREADGROUP, batch of 10, 2
    second block, exit when the stream drains. The loop never triggers
    consolidation: a crawl counts as finished before its embeddings
    land, and the manager re-spawns a consumer when new jobs arrive.
    """
    group = embed_consumer_group_name(crawl_id)
    stream = embed_tasks_key(crawl_id)
    factory = session_factory or get_sessionmaker()
    client = embed_client or get_embedding_client()

    await _reclaim_embed_pending(redis, crawl_id, worker_id)
    log.info("[EMBED] Listening on stream: %s (group: %s)", stream, group)
    idle_count = 0

    while True:
        try:
            raw_data = await redis.xreadgroup(
                groupname=group,
                consumername=worker_id,
                streams={stream: ">"},
                count=_BATCH_SIZE,
                block=_BLOCK_MS,
            )
        except Exception as exc:
            log.debug("[EMBED] Stream poll: %s", exc)
            await asyncio.sleep(0.5)
            continue

        if not raw_data:
            idle_count += 1
            if auto_exit_on_drain and idle_count >= 2:
                if await _embed_group_drained(redis, crawl_id):
                    break
            continue

        idle_count = 0

        for stream_name, messages in raw_data:
            if not messages:
                continue
            for message_id, fields in messages:
                await _process_embed_message(
                    redis,
                    factory,
                    crawl_id,
                    group,
                    stream_name,
                    message_id,
                    fields,
                    client,
                )


async def run_embed_worker_for_crawl(
    crawl_id: str,
    worker_id: Optional[str] = None,
    auto_exit_on_drain: bool = True,
    session_factory=None,
    embed_client: EmbeddingClient | None = None,
) -> None:
    """
    Dedicated background embedding consumer for a specific crawl_id.
    Ensures the embed consumer group exists, consumes embed jobs,
    stores vectors, and exits when the stream drains.
    """
    w_id = worker_id or f"embed-{crawl_id[:8]}"
    log.info("[EMBED_SPAWNER] Starting embedding consumer %s for crawl %s...", w_id, crawl_id)
    redis = create_redis_pool(max_connections=5)
    try:
        await ensure_embed_consumer_group(redis, crawl_id)
        await embed_loop(
            redis=redis,
            crawl_id=crawl_id,
            worker_id=w_id,
            session_factory=session_factory,
            embed_client=embed_client,
            auto_exit_on_drain=auto_exit_on_drain,
        )
        log.info("[EMBED_SPAWNER] Embedding consumer finished for crawl %s.", crawl_id)
    except asyncio.CancelledError:
        log.info("[EMBED_SPAWNER] Embedding consumer cancelled for crawl %s.", crawl_id)
    except Exception as exc:
        log.error("[EMBED_SPAWNER] Error in embedding consumer for crawl %s: %s", crawl_id, exc, exc_info=True)
    finally:
        await redis.aclose()
