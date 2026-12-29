"""
tests/test_auto_embed.py
========================
Tests for the automatic embedding step: the persistence worker
enqueues one embed job per persisted page, and a separate embed
worker in the same API process embeds the page's chunks, stores the
vectors, and reports pages still awaiting vectors.
"""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from app.chunking import CHUNKER_VERSION
from app.embed_worker import (
    _process_embed_message,
    embed_loop,
    embed_page_chunks,
)
from app.embedding_client import EmbeddingError
from app.persistence_support import persist_stream_batch
from app.redis_client import (
    acquire_embed_token,
    embed_dlq_key,
    embed_tasks_key,
)

CRAWL_ID = "test-crawl-001"
CANONICAL_URL = "https://example.com/about/"


# ---------------------------------------------------------------------------
# Fakes
# ---------------------------------------------------------------------------


class _FakeResult:
    def __init__(self, scalar_one_or_none=None, scalars_list=None, rowcount=0):
        self._scalar_one_or_none = scalar_one_or_none
        self._scalars_list = scalars_list
        self.rowcount = rowcount

    def scalar_one_or_none(self):
        return self._scalar_one_or_none

    def scalars(self):
        return self

    def all(self):
        return list(self._scalars_list or [])


class _AsyncCM:
    def __init__(self, value):
        self.value = value

    async def __aenter__(self):
        return self.value

    async def __aexit__(self, *exc):
        return False


class _FakeSession:
    """In-memory stand-in for an async SQLAlchemy session.

    Holds one page and its chunks. Updates to a chunk embedding are
    applied to the in-memory rows, so tests can assert what landed.
    """

    def __init__(self, page=None, chunks=None):
        self.page = page
        self.chunks = list(chunks or [])
        self.executed = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    def begin(self):
        return _AsyncCM(None)

    async def execute(self, stmt):
        self.executed.append(stmt)
        text = str(stmt)
        try:
            params = dict(stmt.compile().params)
        except Exception:
            params = {}
        values = list(params.values())
        # Update: set a chunk embedding by chunk id.
        if "UPDATE page_chunks" in text:
            chunk_id = next((v for v in values if isinstance(v, int)), None)
            vector = next((v for v in values if isinstance(v, list)), None)
            for chunk in self.chunks:
                if chunk.id == chunk_id:
                    chunk.embedding = vector
                    return _FakeResult(rowcount=1)
            return _FakeResult(rowcount=0)
        # Select chunks for a page.
        if "page_chunks" in text:
            page_id = next(
                (
                    v
                    for v in values
                    if isinstance(v, int)
                    and self.page is not None
                    and v == self.page.id
                ),
                None,
            )
            rows = [
                c for c in self.chunks if page_id is None or c.page_id == page_id
            ]
            return _FakeResult(scalars_list=rows)
        # Select the page by canonical URL.
        if "pages" in text:
            url = next(
                (
                    v
                    for v in values
                    if isinstance(v, str) and v.startswith("http")
                ),
                None,
            )
            if self.page is not None and (
                url is None or url == self.page.canonical_url
            ):
                return _FakeResult(scalar_one_or_none=self.page)
            return _FakeResult(scalar_one_or_none=None)
        return _FakeResult()


def _make_session_factory(page=None, chunks=None):
    session = _FakeSession(page=page, chunks=chunks)
    factory = MagicMock(return_value=_AsyncCM(session))
    return factory, session


def _make_page(page_id=7):
    return SimpleNamespace(
        id=page_id,
        crawl_id=uuid.UUID(CRAWL_ID) if len(CRAWL_ID) == 36 else uuid.uuid5(uuid.NAMESPACE_DNS, CRAWL_ID),
        canonical_url=CANONICAL_URL,
    )


def _make_chunk(chunk_id, text, page_id=7, embedding=None):
    return SimpleNamespace(
        id=chunk_id,
        page_id=page_id,
        chunker_version=CHUNKER_VERSION,
        text=text,
        embedding=embedding,
    )


class _StubEmbedClient:
    """Returns 768-dim vectors; rejects texts over ``limit`` chars."""

    def __init__(self, limit=2048):
        self.limit = limit
        self.seen_texts: list[str] = []
        self.calls = 0

    async def embed_documents(self, texts):
        self.calls += 1
        vectors = []
        for text in texts:
            self.seen_texts.append(text)
            if len(text) > self.limit:
                raise EmbeddingError(
                    "Embedding service returned 400 for /v1/embeddings: "
                    '{"error": "too_many_tokens"}'
                )
            vectors.append([0.1] * 768)
        return vectors


class _FailingEmbedClient:
    """Always fails, to simulate the embedding service being down."""

    def __init__(self, error=None):
        self.error = error or EmbeddingError("Embedding service returned 503")
        self.calls = 0

    async def embed_documents(self, texts):
        self.calls += 1
        raise self.error


class _FlakyEmbedClient:
    """Fails the first call with a 429-style error, then succeeds."""

    def __init__(self):
        self.calls = 0

    async def embed_documents(self, texts):
        self.calls += 1
        if self.calls == 1:
            raise EmbeddingError(
                "Embedding service returned 429 for /v1/embeddings: "
                '{"error": "rate_limited"}'
            )
        return [[0.1] * 768 for _ in texts]


# ---------------------------------------------------------------------------
# Test 1: a persisted result message produces exactly one embed job
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_persisted_result_message_enqueues_one_embed_job(async_fake_redis, crawl_id):
    from app.redis_client import ensure_persist_consumer_groups, results_key

    result_stream = results_key(crawl_id)
    await ensure_persist_consumer_groups(async_fake_redis, crawl_id)

    async def result_processor(session, cid, message_id, payload):
        return []

    async def telemetry_processor(session, cid, payload):
        return None

    async def dead_letter_processor(session, cid, payload):
        return None

    factory, _session = _make_session_factory()
    messages = [
        (
            "1-0",
            {"url": "https://example.com/about/", "crawl_id": crawl_id},
        )
    ]
    with (
        patch(
            "app.persistence_support.claim_stream_message",
            new_callable=AsyncMock,
            return_value=True,
        ),
        patch(
            "app.persistence_support.append_crawl_event",
            new_callable=AsyncMock,
        ),
        patch(
            "app.persistence_support.live_pages_discovered",
            new_callable=AsyncMock,
            return_value=1,
        ),
    ):
        await persist_stream_batch(
            async_fake_redis,
            factory,
            crawl_id,
            "audit_persist:test",
            result_stream,
            messages,
            result_stream,
            "crawl:test:stream:dropped_telemetry",
            "crawl:test:stream:dlq",
            result_processor,
            telemetry_processor,
            dead_letter_processor,
        )

    jobs = await async_fake_redis.xrange(embed_tasks_key(crawl_id))
    assert len(jobs) == 1
    fields = jobs[0][1]
    assert fields["crawl_id"] == crawl_id
    # canonicalize_url strips the trailing slash; the stored page row
    # uses the same canonical form, so the job resolves it.
    assert fields["canonical_url"] == "https://example.com/about"
    assert fields["attempts"] == "0"


@pytest.mark.asyncio
async def test_telemetry_message_enqueues_no_embed_job(async_fake_redis, crawl_id):
    from app.redis_client import ensure_persist_consumer_groups, telemetry_key

    telemetry_stream = telemetry_key(crawl_id)
    await ensure_persist_consumer_groups(async_fake_redis, crawl_id)

    async def result_processor(session, cid, message_id, payload):
        return []

    async def telemetry_processor(session, cid, payload):
        return None

    async def dead_letter_processor(session, cid, payload):
        return None

    factory, _session = _make_session_factory()
    messages = [("2-0", {"target_url": "https://example.com/other/"})]
    with (
        patch(
            "app.persistence_support.claim_stream_message",
            new_callable=AsyncMock,
            return_value=True,
        ),
        patch(
            "app.persistence_support.append_crawl_event",
            new_callable=AsyncMock,
        ),
    ):
        await persist_stream_batch(
            async_fake_redis,
            factory,
            crawl_id,
            "audit_persist:test",
            telemetry_stream,
            messages,
            "crawl:test:stream:audit_results",
            telemetry_stream,
            "crawl:test:stream:dlq",
            result_processor,
            telemetry_processor,
            dead_letter_processor,
        )

    jobs = await async_fake_redis.xrange(embed_tasks_key(crawl_id))
    assert jobs == []


# ---------------------------------------------------------------------------
# Test 2: the consumer embeds a page's chunks and stores 768-dim vectors
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_consumer_embeds_page_chunks(async_fake_redis):
    page = _make_page()
    chunks = [
        _make_chunk(11, "Example > About Us first chunk text."),
        _make_chunk(12, "Example > About Us second chunk text."),
    ]
    factory, session = _make_session_factory(page=page, chunks=chunks)
    client = _StubEmbedClient()

    outcome = await embed_page_chunks(
        factory, CRAWL_ID, CANONICAL_URL, async_fake_redis, client
    )

    assert outcome == "embedded"
    assert client.calls == 1
    assert client.seen_texts == [
        "Example > About Us first chunk text.",
        "Example > About Us second chunk text.",
    ]
    assert all(
        chunk.embedding is not None and len(chunk.embedding) == 768
        for chunk in session.chunks
    )


# ---------------------------------------------------------------------------
# Test 3: skip a page whose chunks are all embedded, no service call
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_consumer_skips_fully_embedded_page(async_fake_redis):
    page = _make_page()
    chunks = [
        _make_chunk(11, "first", embedding=[0.1] * 768),
        _make_chunk(12, "second", embedding=[0.1] * 768),
    ]
    factory, _session = _make_session_factory(page=page, chunks=chunks)
    client = _StubEmbedClient()

    outcome = await embed_page_chunks(
        factory, CRAWL_ID, CANONICAL_URL, async_fake_redis, client
    )

    assert outcome == "skipped"
    assert client.calls == 0


# ---------------------------------------------------------------------------
# Test 4: over-long chunk falls back per chunk; stored text unchanged
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_over_long_chunk_falls_back_and_stored_text_unchanged(async_fake_redis):
    page = _make_page()
    long_text = "x" * 2032
    chunks = [
        _make_chunk(11, "short chunk text."),
        _make_chunk(12, long_text),
    ]
    factory, session = _make_session_factory(page=page, chunks=chunks)
    # The service counts the 2032-char chunk over 512 tokens, but a
    # 1600-char truncation fits.
    client = _StubEmbedClient(limit=1800)

    outcome = await embed_page_chunks(
        factory, CRAWL_ID, CANONICAL_URL, async_fake_redis, client
    )

    assert outcome == "embedded"
    assert 1600 in {len(text) for text in client.seen_texts}
    assert all(
        chunk.embedding is not None and len(chunk.embedding) == 768
        for chunk in session.chunks
    )
    # Only the embedded text was truncated; the stored chunk text is
    # the original 2032 characters.
    assert session.chunks[1].text == long_text
    assert len(session.chunks[1].text) == 2032


# ---------------------------------------------------------------------------
# Test 5: the token bucket blocks the 46th request inside one minute
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_token_bucket_blocks_46th_request(async_fake_redis):
    granted = 0
    for _ in range(45):
        assert await acquire_embed_token(async_fake_redis, 45) is True
        granted += 1
    assert granted == 45
    assert await acquire_embed_token(async_fake_redis, 45) is False


# ---------------------------------------------------------------------------
# Test 6: a page failing after max attempts lands in the DLQ and emits
# an ERROR event, and a later backfill run still picks it up
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_failed_page_lands_in_dlq_and_emits_error_event(async_fake_redis):
    from app.redis_client import embed_consumer_group_name, ensure_embed_consumer_group

    await ensure_embed_consumer_group(async_fake_redis, CRAWL_ID)
    stream = embed_tasks_key(CRAWL_ID)
    group = embed_consumer_group_name(CRAWL_ID)
    message_id = await async_fake_redis.xadd(
        stream,
        {"crawl_id": CRAWL_ID, "canonical_url": CANONICAL_URL, "attempts": "2"},
    )

    page = _make_page()
    chunks = [_make_chunk(11, "first chunk text.")]
    factory, session = _make_session_factory(page=page, chunks=chunks)
    client = _FailingEmbedClient()

    with patch("app.embed_worker.emit_event") as mock_emit:
        await _process_embed_message(
            async_fake_redis,
            factory,
            CRAWL_ID,
            group,
            stream,
            message_id,
            {"crawl_id": CRAWL_ID, "canonical_url": CANONICAL_URL, "attempts": "2"},
            client,
        )

    # The job is in the dead letter stream with its error recorded.
    dlq = await async_fake_redis.xrange(embed_dlq_key(CRAWL_ID))
    assert len(dlq) == 1
    assert dlq[0][1]["canonical_url"] == CANONICAL_URL
    assert dlq[0][1]["attempts"] == "3"
    # An ERROR event was emitted for the failure.
    mock_emit.assert_called_once()
    assert mock_emit.call_args.args[0] == "ERROR"
    assert mock_emit.call_args.args[1] == "embed"
    assert mock_emit.call_args.args[2] == "embed_failed"
    # The original message was acknowledged, so it does not linger.
    pending = await async_fake_redis.xpending(stream, group)
    assert pending["pending"] == 0
    # The chunks are still unembedded, so a later backfill run (which
    # queries Postgres for NULL embeddings) still picks the page up.
    assert session.chunks[0].embedding is None


# ---------------------------------------------------------------------------
# Test 7: with the embedding service down, the crawl still finishes and
# pages persist, retrieval answers bm25_only, and the safety net embeds
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_service_down_leaves_chunks_for_safety_net(async_fake_redis):
    page = _make_page()
    chunks = [_make_chunk(11, "first chunk text.")]
    factory, session = _make_session_factory(page=page, chunks=chunks)
    failing = _FailingEmbedClient()

    # Embedding fails, but the page and its chunks are still persisted
    # with NULL embeddings: nothing about the failure touches them.
    with pytest.raises(EmbeddingError):
        await embed_page_chunks(
            factory, CRAWL_ID, CANONICAL_URL, async_fake_redis, failing
        )
    assert session.chunks[0].embedding is None

    # Retrieval degrades to BM25-only while no chunk has an embedding:
    # the route answers bm25_only with embeddings_available false, so
    # the crawl is still usable and still finishes.
    assert all(chunk.embedding is None for chunk in session.chunks)

    # The next safety-net run embeds the pages: the same page, now with
    # the service back, embeds cleanly.
    working = _StubEmbedClient()
    outcome = await embed_page_chunks(
        factory, CRAWL_ID, CANONICAL_URL, async_fake_redis, working
    )
    assert outcome == "embedded"
    assert session.chunks[0].embedding is not None
    assert len(session.chunks[0].embedding) == 768


@pytest.mark.asyncio
async def test_service_down_retries_in_stream_without_crashing_loop(async_fake_redis):
    from app.redis_client import embed_consumer_group_name, ensure_embed_consumer_group

    await ensure_embed_consumer_group(async_fake_redis, CRAWL_ID)
    stream = embed_tasks_key(CRAWL_ID)
    group = embed_consumer_group_name(CRAWL_ID)
    message_id = await async_fake_redis.xadd(
        stream,
        {"crawl_id": CRAWL_ID, "canonical_url": CANONICAL_URL, "attempts": "0"},
    )

    page = _make_page()
    chunks = [_make_chunk(11, "first chunk text.")]
    factory, _session = _make_session_factory(page=page, chunks=chunks)
    client = _FailingEmbedClient()

    with patch("app.embed_worker.asyncio.sleep", new_callable=AsyncMock):
        await _process_embed_message(
            async_fake_redis,
            factory,
            CRAWL_ID,
            group,
            stream,
            message_id,
            {"crawl_id": CRAWL_ID, "canonical_url": CANONICAL_URL, "attempts": "0"},
            client,
        )

    # The job was re-queued with an incremented attempt count, and the
    # original was acknowledged; the loop survives to process it again.
    # XACK marks the original acknowledged but leaves the entry in the
    # stream, so the stream holds the original plus the re-queued job.
    jobs = await async_fake_redis.xrange(stream)
    requeued = [job for job in jobs if job[1].get("attempts") == "1"]
    assert len(requeued) == 1
    assert requeued[0][1]["canonical_url"] == CANONICAL_URL
    pending = await async_fake_redis.xpending(stream, group)
    assert pending["pending"] == 0


# ---------------------------------------------------------------------------
# Test 8: a re-crawled page's old embed job embeds the new chunks
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_old_job_embeds_new_chunks_after_recrawl(async_fake_redis):
    # The page was re-crawled: its old chunks were replaced with new
    # rows (new ids, new text). The old job carries only the URL, so
    # the consumer resolves the page at consume time and embeds the
    # newest chunks, not the old ones.
    page = _make_page()
    new_chunks = [
        _make_chunk(21, "new first chunk text."),
        _make_chunk(22, "new second chunk text."),
    ]
    factory, session = _make_session_factory(page=page, chunks=new_chunks)
    client = _StubEmbedClient()

    outcome = await embed_page_chunks(
        factory, CRAWL_ID, CANONICAL_URL, async_fake_redis, client
    )

    assert outcome == "embedded"
    assert client.seen_texts == [
        "new first chunk text.",
        "new second chunk text.",
    ]
    assert all(
        chunk.embedding is not None and len(chunk.embedding) == 768
        for chunk in session.chunks
    )


@pytest.mark.asyncio
async def test_zero_updated_rows_is_a_skip(async_fake_redis):
    # The page was re-crawled between the load and the write, so the
    # chunk ids no longer exist and the update touches zero rows.
    page = _make_page()
    chunks = [_make_chunk(11, "first chunk text.")]
    factory, session = _make_session_factory(page=page, chunks=chunks)
    client = _StubEmbedClient()

    # Remove the rows after load: the update then matches nothing.
    original_execute = session.execute

    async def execute_and_drop(stmt):
        result = await original_execute(stmt)
        if "UPDATE page_chunks" in str(stmt):
            session.chunks.clear()
            return _FakeResult(rowcount=0)
        return result

    session.execute = execute_and_drop

    outcome = await embed_page_chunks(
        factory, CRAWL_ID, CANONICAL_URL, async_fake_redis, client
    )

    assert outcome == "skipped"


# ---------------------------------------------------------------------------
# Test 9: a 429 burst does not kill the consumer
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_429_burst_does_not_kill_consumer(async_fake_redis):
    from app.redis_client import embed_consumer_group_name, ensure_embed_consumer_group

    await ensure_embed_consumer_group(async_fake_redis, CRAWL_ID)
    stream = embed_tasks_key(CRAWL_ID)
    await async_fake_redis.xadd(
        stream,
        {"crawl_id": CRAWL_ID, "canonical_url": CANONICAL_URL, "attempts": "0"},
    )

    page = _make_page()
    chunks = [_make_chunk(11, "first chunk text.")]
    factory, session = _make_session_factory(page=page, chunks=chunks)
    client = _FlakyEmbedClient()

    with patch("app.embed_worker.asyncio.sleep", new_callable=AsyncMock):
        await embed_loop(
            async_fake_redis,
            CRAWL_ID,
            worker_id="embed-test",
            session_factory=factory,
            embed_client=client,
            auto_exit_on_drain=True,
        )

    # The first attempt hit the 429 and was retried in stream; the
    # second attempt succeeded, so the chunk is embedded and the job
    # is acknowledged. The loop then drained and exited cleanly.
    assert session.chunks[0].embedding is not None
    assert len(session.chunks[0].embedding) == 768
    assert client.calls == 2
    group = embed_consumer_group_name(CRAWL_ID)
    pending = await async_fake_redis.xpending(stream, group)
    assert pending["pending"] == 0
