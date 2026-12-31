"""Tests for query layer Phase 2: chunk, embed, retrieve.

Covers the frozen chunking config, the embedding client (mocked HTTP),
RRF fusion, the retrieval endpoint (mocked DB and embedding service),
the persistence wiring, and migration 6.
"""

from __future__ import annotations

import contextlib
import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest
import pytest_asyncio
from fastapi import Request
from httpx import ASGITransport, AsyncClient
import fakeredis.aioredis

from app.api.app import create_app
from app.api.auth import Principal, require_authenticated_principal
from app.api.deps import get_db, get_redis
from app.chunking import (
    CHUNKER_VERSION,
    MAX_CHARS,
    MAX_TOKENS,
    chunk_markdown,
    estimate_tokens,
)
from app.embedding_client import (
    EmbeddingAuthError,
    EmbeddingClient,
    EmbeddingError,
    embed_chunks_with_fallback,
    embed_one_chunk_with_fallback,
    strip_leading_article,
)
from app.models.schema import Page, PageChunk
from app.persistence_worker import process_result_message
from app.retrieval import fuse_bm25_vector, reciprocal_rank_fusion

LONG_PARA = " ".join(["word"] * 600)
LONG_DOC = (
    "# About Us\n\n"
    + LONG_PARA
    + "\n\n## Services\n\n"
    + "\n".join(f"- service {i} " + "detail " * 15 for i in range(20))
    + "\n\n| Name | Price |\n| --- | --- |\n"
    + "\n".join(f"| item {i} | {i} |" for i in range(40))
    + "\n\n```python\ndef alpha():\n    pass\n\n\ndef beta():\n    pass\n```\n"
)


# ---------------------------------------------------------------------------
# Chunking
# ---------------------------------------------------------------------------


def test_empty_markdown_chunks_to_nothing():
    assert chunk_markdown("") == []
    assert chunk_markdown("   \n\n  ") == []


def test_breadcrumb_prepended_to_every_chunk():
    chunks = chunk_markdown(LONG_DOC, page_title="Joule Dynamics")
    assert len(chunks) >= 2
    for chunk in chunks:
        assert chunk.text.startswith("Joule Dynamics > About")
        assert chunk.breadcrumb.startswith("Joule Dynamics > About")
        assert chunk.token_count <= MAX_TOKENS
        assert chunk.char_count <= MAX_CHARS


def test_chunk_caps_hold_on_long_document():
    chunks = chunk_markdown(LONG_DOC, page_title="Joule Dynamics")
    assert chunks
    assert max(c.token_count for c in chunks) <= MAX_TOKENS
    assert max(c.char_count for c in chunks) <= MAX_CHARS


def test_overlap_inside_section_only():
    text = "# Section\n\n" + "\n\n".join(
        f"Paragraph {i}. " + "sentence " * 60 for i in range(6)
    )
    chunks = chunk_markdown(text, page_title="T")
    assert len(chunks) >= 2
    first_tail = chunks[0].body[-200:]
    assert any(word in chunks[1].body for word in first_tail.split()[-5:])


def test_table_splits_between_rows_with_header_repeated():
    rows = "\n".join(f"| item {i} | value {i} with padding text here |" for i in range(80))
    doc = "# Prices\n\n| Name | Value |\n| --- | --- |\n" + rows
    chunks = chunk_markdown(doc, page_title="T")
    assert len(chunks) >= 2
    for chunk in chunks:
        if "| item" in chunk.body:
            assert "| Name | Value |" in chunk.body
    joined = "\n".join(c.body for c in chunks)
    for i in range(80):
        assert f"| item {i} |" in joined


def test_code_split_reemits_fence_and_language():
    body = "\n\n".join(
        f"def func_{i}():\n    # " + "comment " * 40 + "\n    return 1"
        for i in range(30)
    )
    doc = "# Code\n\n```python\n" + body + "\n```\n"
    chunks = chunk_markdown(doc, page_title="T")
    assert len(chunks) >= 2
    for chunk in chunks:
        if "def func_" in chunk.body:
            assert chunk.body.count("```python") >= 1


def test_list_splits_between_items():
    doc = "# List\n\n" + "\n".join(
        f"- item {i} " + "detail " * 20 for i in range(40)
    )
    chunks = chunk_markdown(doc, page_title="T")
    assert len(chunks) >= 2
    joined = "\n".join(c.body for c in chunks)
    for i in range(40):
        assert f"item {i}" in joined


def test_short_document_is_one_chunk_not_fragments():
    # A short page with a tiny tail paragraph stays a single chunk:
    # the floor merges tiny fragments instead of leaving them alone.
    doc = "# Big\n\n" + "word " * 100 + "\n\nTiny tail."
    chunks = chunk_markdown(doc, page_title="T")
    assert len(chunks) == 1
    assert "Tiny tail." in chunks[0].body
    assert chunks[0].token_count >= 100 or len(chunks) == 1


def test_title_falls_back_to_first_heading():
    chunks = chunk_markdown("# Real Title\n\nSome body text here.")
    assert chunks
    assert chunks[0].breadcrumb.startswith("Real Title")


def test_chunk_offsets_are_ordered_and_inside_source():
    doc = "# A\n\nFirst paragraph here.\n\n# B\n\nSecond paragraph here."
    chunks = chunk_markdown(doc, page_title="T")
    assert len(chunks) == 2
    assert chunks[0].start_offset < chunks[0].end_offset
    assert chunks[0].end_offset <= chunks[1].start_offset
    assert chunks[1].end_offset <= len(doc)


# ---------------------------------------------------------------------------
# Embedding client (mocked HTTP)
# ---------------------------------------------------------------------------


def _mock_client(handler) -> EmbeddingClient:
    transport = httpx.MockTransport(handler)
    http = httpx.AsyncClient(transport=transport, base_url="https://space.test")
    return EmbeddingClient(
        base_url="https://space.test", api_key="test-key", http_client=http
    )


def _embedding_payload(vector):
    return {"data": [{"embedding": vector, "index": 0}]}


async def test_embed_documents_batches_at_eight():
    calls: list[int] = []
    vector = [0.1] * 768

    def handler(request: httpx.Request) -> httpx.Response:
        import json

        inputs = json.loads(request.content)["input"]
        calls.append(len(inputs))
        return httpx.Response(
            200, json={"data": [{"embedding": vector} for _ in inputs]}
        )

    client = _mock_client(handler)
    vectors = await client.embed_documents(["text"] * 9)
    assert calls == [8, 1]
    assert len(vectors) == 9
    assert len(vectors[0]) == 768


async def test_embed_rejects_over_limit_input():
    client = _mock_client(lambda request: httpx.Response(200, json={}))
    with pytest.raises(ValueError, match="2048"):
        await client.embed_documents(["x" * 2049])
    with pytest.raises(ValueError, match="query.*document"):
        await client.embed_texts(["ok"], input_type="bogus")


async def test_embed_401_is_a_loud_auth_error():
    client = _mock_client(lambda request: httpx.Response(401, json={}))
    with pytest.raises(EmbeddingAuthError, match="401"):
        await client.embed_query("hello")


async def test_embed_429_waits_and_retries(monkeypatch):
    calls: list[int] = []
    vector = [0.1] * 768
    slept: list[float] = []

    async def _sleep(seconds: float) -> None:
        slept.append(seconds)

    monkeypatch.setattr("app.embedding_client.asyncio.sleep", _sleep)

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(1)
        if len(calls) <= 2:
            return httpx.Response(429, json={"error": "rate_limited"})
        return httpx.Response(200, json={"data": [{"embedding": vector}]})

    client = _mock_client(handler)
    vectors = await client.embed_query("hello")
    assert len(vectors) == 768
    assert len(calls) == 3
    assert slept == [60.0, 60.0]


async def test_embed_429_exhausted_raises(monkeypatch):
    async def _sleep(seconds: float) -> None:
        return None

    monkeypatch.setattr("app.embedding_client.asyncio.sleep", _sleep)
    client = _mock_client(
        lambda request: httpx.Response(429, json={"error": "rate_limited"})
    )
    with pytest.raises(EmbeddingError, match="429"):
        await client.embed_query("hello")


async def test_embed_retries_503_then_succeeds():
    attempts = {"n": 0}
    vector = [0.2] * 768

    def handler(request: httpx.Request) -> httpx.Response:
        attempts["n"] += 1
        if attempts["n"] < 3:
            return httpx.Response(503, json={})
        return httpx.Response(200, json=_embedding_payload(vector))

    client = _mock_client(handler)
    vectors = await client.embed_query("hello")
    assert attempts["n"] == 3
    assert vectors == vector


async def test_rerank_returns_best_first():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "data": [
                    {"index": 0, "score": 0.1},
                    {"index": 1, "score": 0.9},
                ]
            },
        )

    client = _mock_client(handler)
    scored = await client.rerank("q", ["a", "b"], top_n=1)
    assert scored == [{"index": 1, "score": 0.9}]
    with pytest.raises(ValueError, match="50"):
        await client.rerank("q", ["x"] * 51)


async def test_extract_names_strips_leading_article():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "data": [
                    {
                        "text": "the Zibeh Institute of Technology",
                        "label": "ORG",
                        "start_char": 0,
                        "end_char": 34,
                    },
                    {"text": "John Ibrahim", "label": "PERSON", "start_char": 40, "end_char": 52},
                    {"text": "Jos", "label": "GPE", "start_char": 60, "end_char": 63},
                ]
            },
        )

    client = _mock_client(handler)
    names = await client.extract_names("x")
    assert names[0]["text"] == "Zibeh Institute of Technology"
    assert names[1]["text"] == "John Ibrahim"
    assert all(n["label"] in ("PERSON", "ORG") for n in names)
    assert strip_leading_article("An Apple") == "Apple"
    assert strip_leading_article("No article") == "No article"


# ---------------------------------------------------------------------------
# RRF fusion
# ---------------------------------------------------------------------------


def test_rrf_chunk_in_both_lists_beats_single_list():
    fused = fuse_bm25_vector([1, 2], [2, 3])
    assert fused[0][0] == 2
    assert fused[1][0] in (1, 3)


def test_rrf_equal_weights_and_k60():
    fused = reciprocal_rank_fusion([[10], [20]], weights=[0.5, 0.5], k=60)
    assert fused[0][1] == pytest.approx(0.5 / 61)
    assert fused[0][0] == 10
    assert fused[1][0] == 20


def test_rrf_empty_lists():
    assert fuse_bm25_vector([], []) == []


# ---------------------------------------------------------------------------
# Retrieval endpoint (mocked DB and embedding service)
# ---------------------------------------------------------------------------


@pytest_asyncio.fixture
async def mock_db_session() -> AsyncMock:
    session = AsyncMock()
    session.add = MagicMock()
    session.commit = AsyncMock()
    session.flush = AsyncMock()
    return session


@pytest_asyncio.fixture
async def test_redis():
    client = fakeredis.aioredis.FakeRedis(decode_responses=True)
    yield client
    await client.aclose()


@pytest_asyncio.fixture
async def client(mock_db_session: AsyncMock, test_redis):
    app = create_app()

    async def override_get_db():
        yield mock_db_session

    async def override_get_redis():
        yield test_redis

    async def override_auth(request: Request):
        principal = Principal(subject="test-operator", actor_type="operator")
        request.state.principal = principal
        return principal

    app.dependency_overrides[get_db] = override_get_db
    app.dependency_overrides[get_redis] = override_get_redis
    app.dependency_overrides[require_authenticated_principal] = override_auth
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as http:
        yield http


def _crawl_result(crawl_uuid):
    result = MagicMock()
    result.scalar_one_or_none.return_value = crawl_uuid
    return result


def _rows_result(rows):
    result = MagicMock()
    result.all.return_value = rows
    return result


def _make_chunk(chunk_id, page_id, text):
    return PageChunk(
        id=chunk_id,
        crawl_id=uuid.uuid4(),
        page_id=page_id,
        chunk_index=chunk_id,
        chunker_version=CHUNKER_VERSION,
        text=text,
        heading_path=["About"],
        breadcrumb="T > About",
        token_count=estimate_tokens(text),
        char_count=len(text),
        start_offset=0,
        end_offset=len(text),
    )


def _make_page(page_id, url):
    return Page(
        id=page_id,
        crawl_id=uuid.uuid4(),
        url=url,
        canonical_url=url,
        metadata_={"title": "About"},
    )


async def test_retrieve_bm25_only_when_embeddings_absent(client, mock_db_session):
    crawl_uuid = uuid.uuid4()
    chunk = _make_chunk(7, 42, "T > About\n\nJoule Dynamics builds AI systems.")
    page = _make_page(42, "https://jouledynamics.me/about")
    mock_db_session.execute.side_effect = [
        _crawl_result(crawl_uuid),
        _rows_result([(7, 0.8)]),
        _rows_result([(chunk, page)]),
    ]
    with patch(
        "app.api.routes.retrieval.embedding_configured", return_value=False
    ):
        resp = await client.post(
            f"/api/crawls/{crawl_uuid}/retrieve",
            json={"query": "AI systems", "limit": 10},
        )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["retrieval_mode"] == "bm25_only"
    assert body["embeddings_available"] is False
    assert body["reranked"] is False
    assert body["reason"]["code"] == "embedding_unconfigured"
    assert len(body["results"]) == 1
    result = body["results"][0]
    assert result["chunk_id"] == 7
    assert result["page_id"] == 42
    assert result["url"] == "https://jouledynamics.me/about"
    assert result["bm25_rank"] == 1
    assert result["vector_rank"] is None
    assert result["start_offset"] == 0
    assert result["end_offset"] == len(chunk.text)


async def test_retrieve_hybrid_fuses_and_reranks(client, mock_db_session):
    crawl_uuid = uuid.uuid4()
    chunk_a = _make_chunk(1, 10, "T > About\n\nAlpha text about courses.")
    chunk_b = _make_chunk(2, 11, "T > About\n\nBeta text about courses.")
    page_a = _make_page(10, "https://www.zibeh.ng/a")
    page_b = _make_page(11, "https://www.zibeh.ng/b")
    mock_db_session.execute.side_effect = [
        _crawl_result(crawl_uuid),
        _rows_result([(1, 0.9), (2, 0.5)]),
        _rows_result([(2, 0.01), (1, 0.05)]),
        _rows_result([(chunk_a, page_a), (chunk_b, page_b)]),
    ]
    mock_embed = AsyncMock()
    mock_embed.embed_query.return_value = [0.1] * 768
    mock_embed.rerank.return_value = [
        {"index": 1, "score": 0.9},
        {"index": 0, "score": 0.2},
    ]
    with (
        patch(
            "app.api.routes.retrieval.embedding_configured", return_value=True
        ),
        patch(
            "app.api.routes.retrieval.get_embedding_client",
            return_value=mock_embed,
        ),
    ):
        resp = await client.post(
            f"/api/crawls/{crawl_uuid}/retrieve",
            json={"query": "courses", "limit": 10},
        )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["retrieval_mode"] == "hybrid"
    assert body["embeddings_available"] is True
    assert body["reranked"] is True
    assert "reason" not in body
    assert body["total_candidates"] == 2
    # Reranker put chunk 2 (candidate index 1) first.
    assert [r["chunk_id"] for r in body["results"]] == [2, 1]
    assert body["results"][0]["rerank_score"] == pytest.approx(0.9)
    assert body["results"][0]["rrf_score"] is not None
    assert body["results"][0]["heading_path"] == ["About"]


async def test_retrieve_embedding_leg_failure_carries_reason(
    client, mock_db_session
):
    crawl_uuid = uuid.uuid4()
    chunk = _make_chunk(7, 42, "T > About\n\nJoule Dynamics builds AI systems.")
    page = _make_page(42, "https://jouledynamics.me/about")
    mock_db_session.execute.side_effect = [
        _crawl_result(crawl_uuid),
        _rows_result([(7, 0.8)]),
        _rows_result([(chunk, page)]),
    ]
    mock_embed = AsyncMock()
    mock_embed.embed_query.side_effect = EmbeddingError(
        "embedding service down"
    )
    mock_embed.rerank.return_value = [{"index": 0, "score": 0.9}]
    with (
        patch(
            "app.api.routes.retrieval.embedding_configured", return_value=True
        ),
        patch(
            "app.api.routes.retrieval.get_embedding_client",
            return_value=mock_embed,
        ),
    ):
        resp = await client.post(
            f"/api/crawls/{crawl_uuid}/retrieve",
            json={"query": "AI systems", "limit": 10},
        )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["retrieval_mode"] == "bm25_only"
    assert body["embeddings_available"] is False
    assert body["reason"]["code"] == "embedding_error"


async def test_retrieve_reranker_too_many_tokens_carries_reason(
    client, mock_db_session
):
    crawl_uuid = uuid.uuid4()
    chunk_a = _make_chunk(1, 10, "T > About\n\nAlpha text about courses.")
    chunk_b = _make_chunk(2, 11, "T > About\n\nBeta text about courses.")
    page_a = _make_page(10, "https://www.zibeh.ng/a")
    page_b = _make_page(11, "https://www.zibeh.ng/b")
    mock_db_session.execute.side_effect = [
        _crawl_result(crawl_uuid),
        _rows_result([(1, 0.9), (2, 0.5)]),
        _rows_result([(2, 0.01), (1, 0.05)]),
        _rows_result([(chunk_a, page_a), (chunk_b, page_b)]),
    ]
    mock_embed = AsyncMock()
    mock_embed.embed_query.return_value = [0.1] * 768
    mock_embed.rerank.side_effect = EmbeddingError(
        "Embedding service returned 400 for /v1/rerank: "
        '{"error": "too_many_tokens"}'
    )
    with (
        patch(
            "app.api.routes.retrieval.embedding_configured", return_value=True
        ),
        patch(
            "app.api.routes.retrieval.get_embedding_client",
            return_value=mock_embed,
        ),
    ):
        resp = await client.post(
            f"/api/crawls/{crawl_uuid}/retrieve",
            json={"query": "courses", "limit": 10},
        )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["retrieval_mode"] == "hybrid"
    assert body["embeddings_available"] is True
    assert body["reranked"] is False
    assert body["reason"]["code"] == "reranker_too_many_tokens"
    assert [r["chunk_id"] for r in body["results"]] == [1, 2]


class _SpanRecorder:
    """Records the names of spans opened through a patched trace_span."""

    def __init__(self) -> None:
        self.names: list[str] = []

    @contextlib.contextmanager
    def span(self, name, attributes=None):
        self.names.append(name)
        yield None


async def test_retrieve_opens_retrieval_spans(client, mock_db_session):
    crawl_uuid = uuid.uuid4()
    chunk_a = _make_chunk(1, 10, "T > About\n\nAlpha text about courses.")
    chunk_b = _make_chunk(2, 11, "T > About\n\nBeta text about courses.")
    page_a = _make_page(10, "https://www.zibeh.ng/a")
    page_b = _make_page(11, "https://www.zibeh.ng/b")
    mock_db_session.execute.side_effect = [
        _crawl_result(crawl_uuid),
        _rows_result([(1, 0.9), (2, 0.5)]),
        _rows_result([(2, 0.01), (1, 0.05)]),
        _rows_result([(chunk_a, page_a), (chunk_b, page_b)]),
    ]
    mock_embed = AsyncMock()
    mock_embed.embed_query.return_value = [0.1] * 768
    mock_embed.rerank.return_value = [
        {"index": 1, "score": 0.9},
        {"index": 0, "score": 0.2},
    ]
    recorder = _SpanRecorder()
    with (
        patch(
            "app.api.routes.retrieval.embedding_configured", return_value=True
        ),
        patch(
            "app.api.routes.retrieval.get_embedding_client",
            return_value=mock_embed,
        ),
        patch("app.api.routes.retrieval.trace_span", new=recorder.span),
    ):
        resp = await client.post(
            f"/api/crawls/{crawl_uuid}/retrieve",
            json={"query": "courses", "limit": 10},
        )
    assert resp.status_code == 200, resp.text
    assert recorder.names == [
        "retrieval",
        "retrieval.bm25",
        "retrieval.vector",
        "retrieval.rerank",
    ]


async def test_retrieve_bm25_only_opens_bm25_span_only(client, mock_db_session):
    crawl_uuid = uuid.uuid4()
    chunk = _make_chunk(7, 42, "T > About\n\nJoule Dynamics builds AI systems.")
    page = _make_page(42, "https://jouledynamics.me/about")
    mock_db_session.execute.side_effect = [
        _crawl_result(crawl_uuid),
        _rows_result([(7, 0.8)]),
        _rows_result([(chunk, page)]),
    ]
    recorder = _SpanRecorder()
    with (
        patch(
            "app.api.routes.retrieval.embedding_configured", return_value=False
        ),
        patch("app.api.routes.retrieval.trace_span", new=recorder.span),
    ):
        resp = await client.post(
            f"/api/crawls/{crawl_uuid}/retrieve",
            json={"query": "AI systems", "limit": 10},
        )
    assert resp.status_code == 200, resp.text
    assert resp.json()["retrieval_mode"] == "bm25_only"
    assert recorder.names == ["retrieval", "retrieval.bm25"]


async def test_retrieve_unknown_crawl_is_404(client, mock_db_session):
    crawl_uuid = uuid.uuid4()
    result = MagicMock()
    result.scalar_one_or_none.return_value = None
    mock_db_session.execute.side_effect = [result]
    resp = await client.post(
        f"/api/crawls/{crawl_uuid}/retrieve", json={"query": "x"}
    )
    assert resp.status_code == 404


# ---------------------------------------------------------------------------
# Persistence wiring
# ---------------------------------------------------------------------------


async def test_process_result_message_writes_chunks():
    mock_session = AsyncMock()
    mock_session.add = MagicMock()
    mock_result = MagicMock()
    mock_result.scalar_one_or_none.return_value = None
    mock_result.scalar_one.return_value = 42
    mock_session.execute.return_value = mock_result

    payload = {
        "schema_version": "1",
        "crawl_id": "test-crawl",
        "url": "https://example.com/about/",
        "status_code": "200",
        "raw_markdown": LONG_DOC,
        "contacts": '{"emails": [], "phones": []}',
        "extraction_methods": '["markitdown"]',
        "domain": "example.com",
    }
    with patch(
        "app.persistence_worker.storage_client.upload_markdown",
        new_callable=AsyncMock,
    ) as mock_upload:
        mock_upload.return_value = "appwrite_md_file_123"
        await process_result_message(mock_session, "test-crawl", "msg-1", payload)

    added = [call[0][0] for call in mock_session.add.call_args_list]
    chunks = [o for o in added if isinstance(o, PageChunk)]
    expected = chunk_markdown(LONG_DOC, page_title="", page_url="https://example.com/about/")
    assert len(chunks) == len(expected)
    assert chunks
    for chunk in chunks:
        assert chunk.page_id == 42
        assert chunk.chunker_version == CHUNKER_VERSION
        assert chunk.embedding is None
        assert chunk.token_count <= MAX_TOKENS
        assert chunk.char_count <= MAX_CHARS
    assert [c.chunk_index for c in chunks] == list(range(len(chunks)))


# ---------------------------------------------------------------------------
# Migration 6
# ---------------------------------------------------------------------------


def test_migration_6_registered_and_self_contained():
    from app.db.migrations import _MIGRATIONS, _add_page_chunks

    versions = {version: name for version, name, _ in _MIGRATIONS}
    assert versions[6] == "add_page_chunks"
    assert versions[5] == "add_page_search_text_and_vector"
    assert versions[4] == "reconcile_n5_depth_dropped_inventory"
    ordered = [version for version, _, _ in _MIGRATIONS]
    assert ordered.index(5) < ordered.index(6)

    connection = MagicMock()
    _add_page_chunks(connection)
    statements = "".join(
        str(call.args[0]) for call in connection.execute.call_args_list
    )
    assert "page_chunks" in statements
    assert "VECTOR(768)" in statements
    # The migration must not reference the Phase 1 page search columns:
    # its generated vector is built from the chunk text itself.
    assert "search_text" not in statements
    assert "coalesce(text, '')" in statements
    assert "uq_page_chunk_version" in statements


# ---------------------------------------------------------------------------
# Backfill chunks: embed fallback for over-long chunks
# ---------------------------------------------------------------------------


class _StubEmbedClient:
    """Fake embed client that rejects texts over a char limit."""

    def __init__(self, limit: int = 1800):
        self.limit = limit
        self.seen_lengths: list[int] = []

    async def embed_documents(self, texts):
        for text in texts:
            self.seen_lengths.append(len(text))
            if len(text) > self.limit:
                raise EmbeddingError(
                    'Embedding service returned 400 for /v1/embeddings: '
                    '{"error":"too_many_tokens"}'
                )
        return [[0.1] * 768 for _ in texts]


def _fake_chunk(text: str):
    return SimpleNamespace(text=text)


async def test_backfill_embed_fallback_truncates_over_long_chunk():
    # A 2032-char chunk passes the len//4 estimate (508 tokens) but the
    # service's own tokenizer counts it over 512, so it is rejected.
    # The fallback must embed it from truncated text, not lose the page.
    stub = _StubEmbedClient(limit=1800)
    chunks = [_fake_chunk("hello"), _fake_chunk("x" * 2032)]
    vectors = await embed_chunks_with_fallback(stub, chunks)
    assert len(vectors) == 2
    assert all(vector is not None and len(vector) == 768 for vector in vectors)
    assert 2032 in stub.seen_lengths
    assert 1600 in stub.seen_lengths


async def test_backfill_embed_fallback_leaves_chunk_unembedded_when_still_too_long():
    stub = _StubEmbedClient(limit=0)
    assert await embed_one_chunk_with_fallback(stub, "x" * 2032) is None


async def test_backfill_embed_fallback_raises_non_token_errors():
    class _AuthStub:
        async def embed_documents(self, texts):
            raise EmbeddingAuthError("Embedding service rejected the API key (401).")

    with pytest.raises(EmbeddingAuthError):
        await embed_one_chunk_with_fallback(_AuthStub(), "hello")
