"""Tests for query layer Phase 3: the ask endpoint.

The ask endpoint routes a question (local or global) with NER plus
rules, retrieves the covering chunks with the shared retrieval core,
and answers from the retrieved evidence only. "The site does not say"
is a valid answer when no chunk covers the question.
"""

from __future__ import annotations

import contextlib
import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import fakeredis.aioredis
import pytest
import pytest_asyncio
from fastapi import Request
from httpx import ASGITransport, AsyncClient

from app.api.app import create_app
from app.api.auth import Principal, require_authenticated_principal
from app.api.deps import get_db, get_redis
from app.api.routes.ask import (
    NOT_STATED_ANSWER,
    _covers,
    _route_for,
)
from app.embedding_client import EmbeddingError
from app.llm_client import LLMError
from app.models.schema import Page, PageChunk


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


def _result(chunk_id, snippet, rerank_score=None, bm25_rank=1):
    return {
        "chunk_id": chunk_id,
        "page_id": 10,
        "url": "https://www.zibeh.ng/about",
        "title": "About",
        "heading_path": ["About ZIT"],
        "breadcrumb": "About ZIT",
        "snippet": snippet,
        "start_offset": 0,
        "end_offset": len(snippet),
        "bm25_rank": bm25_rank,
        "vector_rank": 1,
        "rrf_score": 0.01,
        "rerank_score": rerank_score,
    }


def _retrieval(results, reranked=True, mode="hybrid"):
    return {
        "query": "q",
        "crawl_id": "x",
        "retrieval_mode": mode,
        "embeddings_available": mode == "hybrid",
        "reranked": reranked,
        "total_candidates": len(results),
        "results": results,
    }


def _ner_mock(entities):
    mock_embed = AsyncMock()
    mock_embed.extract_names.return_value = entities
    return mock_embed


def _patch_ner(entities):
    return (
        patch("app.ask_core.embedding_configured", return_value=True),
        patch(
            "app.ask_core.get_embedding_client",
            return_value=_ner_mock(entities),
        ),
    )


class _SpanRecorder:
    """Records the names of spans opened through a patched trace_span."""

    def __init__(self) -> None:
        self.names: list[str] = []

    @contextlib.contextmanager
    def span(self, name, attributes=None):
        self.names.append(name)
        yield None


async def test_ask_opens_ask_span(client, mock_db_session):
    crawl_uuid = uuid.uuid4()
    mock_db_session.execute.side_effect = [_crawl_result(crawl_uuid)]
    retrieval = _retrieval(
        [_result(1, "We offer 45 professional courses.", rerank_score=0.9)]
    )
    recorder = _SpanRecorder()
    ner_patches = _patch_ner([])
    with (
        ner_patches[0],
        ner_patches[1],
        patch(
            "app.api.routes.ask.run_retrieval",
            new=AsyncMock(return_value=retrieval),
        ),
        patch("app.api.routes.ask.trace_span", new=recorder.span),
    ):
        resp = await client.post(
            f"/api/crawls/{crawl_uuid}/ask",
            json={"question": "How many courses are offered?", "limit": 10},
        )
    assert resp.status_code == 200, resp.text
    assert recorder.names == ["ask"]


def test_route_for_person_is_local():
    assert _route_for([{"text": "Ada Lovelace", "label": "PERSON"}]) == "local"


def test_route_for_org_is_local():
    assert _route_for([{"text": "ZIT", "label": "ORG"}]) == "local"


def test_route_for_no_entity_is_global():
    assert _route_for([]) == "global"


def test_covers_needs_rerank_score_above_threshold():
    covered = _retrieval([_result(1, "We offer 45 courses.", rerank_score=0.9)])
    assert _covers(covered) is True
    bare = _retrieval([_result(1, "Unrelated text.", rerank_score=-10.5)])
    assert _covers(bare) is False
    empty = _retrieval([], reranked=True)
    assert _covers(empty) is False


def test_covers_threshold_boundary():
    just_above = _retrieval([_result(1, "Marginal text.", rerank_score=-3.9)])
    assert _covers(just_above) is True
    at_threshold = _retrieval([_result(1, "Marginal text.", rerank_score=-4.0)])
    assert _covers(at_threshold) is False


def test_rerank_threshold_default_is_measured_value():
    from app.config import Settings

    assert Settings().RERANK_RELEVANCE_THRESHOLD == -4.0


def test_covers_bm25_only_counts_any_result():
    bare = _retrieval(
        [_result(1, "Matched text.", rerank_score=None)], reranked=False, mode="bm25_only"
    )
    assert _covers(bare) is True
    assert _covers(_retrieval([], reranked=False, mode="bm25_only")) is False


async def test_ask_global_route_answers_from_top_chunk(client, mock_db_session):
    crawl_uuid = uuid.uuid4()
    mock_db_session.execute.side_effect = [_crawl_result(crawl_uuid)]
    retrieval = _retrieval(
        [_result(1, "We offer 45 professional courses.", rerank_score=0.9)]
    )
    ner_patches = _patch_ner([])
    with (
        ner_patches[0],
        ner_patches[1],
        patch(
            "app.api.routes.ask.run_retrieval",
            new=AsyncMock(return_value=retrieval),
        ),
    ):
        resp = await client.post(
            f"/api/crawls/{crawl_uuid}/ask",
            json={"question": "How many courses are offered?", "limit": 10},
        )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["route"] == "global"
    assert body["named_entities"] == []
    assert body["answered"] is True
    assert body["verdict"] == "answered"
    assert body["answer"] == "We offer 45 professional courses."
    assert "reason" not in body
    assert len(body["evidence"]) == 1
    assert body["evidence"][0]["rank"] == 1
    assert body["evidence"][0]["chunk_id"] == 1
    assert body["evidence"][0]["url"] == "https://www.zibeh.ng/about"
    assert body["retrieval_mode"] == "hybrid"


async def test_ask_local_route_names_entity(client, mock_db_session):
    crawl_uuid = uuid.uuid4()
    mock_db_session.execute.side_effect = [_crawl_result(crawl_uuid)]
    retrieval = _retrieval(
        [_result(1, "Ada Lovelace leads the programme.", rerank_score=0.8)]
    )
    ner_patches = _patch_ner([{"text": "Ada Lovelace", "label": "PERSON"}])
    with (
        ner_patches[0],
        ner_patches[1],
        patch(
            "app.api.routes.ask.run_retrieval",
            new=AsyncMock(return_value=retrieval),
        ),
    ):
        resp = await client.post(
            f"/api/crawls/{crawl_uuid}/ask",
            json={"question": "Who leads the programme?", "limit": 10},
        )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["route"] == "local"
    assert body["named_entities"] == [
        {"text": "Ada Lovelace", "label": "PERSON"}
    ]
    assert body["answered"] is True


async def test_ask_not_stated_when_no_covering_chunk(client, mock_db_session):
    crawl_uuid = uuid.uuid4()
    mock_db_session.execute.side_effect = [_crawl_result(crawl_uuid)]
    retrieval = _retrieval(
        [_result(1, "Unrelated text about something else.", rerank_score=-10.5)]
    )
    ner_patches = _patch_ner([])
    with (
        ner_patches[0],
        ner_patches[1],
        patch(
            "app.api.routes.ask.run_retrieval",
            new=AsyncMock(return_value=retrieval),
        ),
    ):
        resp = await client.post(
            f"/api/crawls/{crawl_uuid}/ask",
            json={"question": "What is the refund policy?", "limit": 10},
        )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["answered"] is False
    assert body["verdict"] == "not_stated"
    assert body["answer"] == NOT_STATED_ANSWER
    assert body["reason"]["code"] == "not_covered"
    assert len(body["evidence"]) == 1


async def test_ask_propagates_retrieval_reason_when_leg_fails(
    client, mock_db_session
):
    crawl_uuid = uuid.uuid4()
    mock_db_session.execute.side_effect = [_crawl_result(crawl_uuid)]
    retrieval = _retrieval(
        [_result(1, "We offer 45 professional courses.", rerank_score=0.9)],
        mode="bm25_only",
    )
    retrieval["reason"] = {
        "code": "embedding_error",
        "detail": "Embedding leg failed, retrieval ran BM25-only.",
    }
    ner_patches = _patch_ner([])
    with (
        ner_patches[0],
        ner_patches[1],
        patch(
            "app.api.routes.ask.run_retrieval",
            new=AsyncMock(return_value=retrieval),
        ),
    ):
        resp = await client.post(
            f"/api/crawls/{crawl_uuid}/ask",
            json={"question": "How many courses are offered?", "limit": 10},
        )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["answered"] is True
    assert body["verdict"] == "answered"
    assert body["reason"]["code"] == "embedding_error"


async def test_ask_does_not_propagate_unconfigured_reason(
    client, mock_db_session
):
    crawl_uuid = uuid.uuid4()
    mock_db_session.execute.side_effect = [_crawl_result(crawl_uuid)]
    retrieval = _retrieval(
        [_result(1, "We offer 45 professional courses.", rerank_score=0.9)],
        mode="bm25_only",
    )
    retrieval["reason"] = {
        "code": "embedding_unconfigured",
        "detail": "Embedding service is not configured.",
    }
    ner_patches = _patch_ner([])
    with (
        ner_patches[0],
        ner_patches[1],
        patch(
            "app.api.routes.ask.run_retrieval",
            new=AsyncMock(return_value=retrieval),
        ),
    ):
        resp = await client.post(
            f"/api/crawls/{crawl_uuid}/ask",
            json={"question": "How many courses are offered?", "limit": 10},
        )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["answered"] is True
    assert body["verdict"] == "answered"
    assert "reason" not in body


async def test_ask_fallback_to_both_when_local_uncovered(client, mock_db_session):
    crawl_uuid = uuid.uuid4()
    mock_db_session.execute.side_effect = [_crawl_result(crawl_uuid)]
    bare = _retrieval(
        [_result(1, "Unrelated text.", rerank_score=-10.5)]
    )
    focused = _retrieval(
        [_result(2, "ZIT partners with GIZ and SMEDAN.", rerank_score=0.7)]
    )
    ner_patches = _patch_ner([{"text": "ZIT", "label": "ORG"}])
    run_mock = AsyncMock(side_effect=[bare, focused])
    with (
        ner_patches[0],
        ner_patches[1],
        patch("app.api.routes.ask.run_retrieval", new=run_mock),
    ):
        resp = await client.post(
            f"/api/crawls/{crawl_uuid}/ask",
            json={"question": "Who are ZIT's partners?", "limit": 10},
        )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["route"] == "both"
    assert body["answered"] is True
    assert body["answer"] == "ZIT partners with GIZ and SMEDAN."
    assert run_mock.await_count == 2
    retry_query = run_mock.await_args_list[1].args[2]
    assert "ZIT" in retry_query


async def test_ask_ner_failure_routes_global(client, mock_db_session):
    crawl_uuid = uuid.uuid4()
    mock_db_session.execute.side_effect = [_crawl_result(crawl_uuid)]
    retrieval = _retrieval(
        [_result(1, "We offer 45 professional courses.", rerank_score=0.9)]
    )
    mock_embed = AsyncMock()
    mock_embed.extract_names.side_effect = EmbeddingError("NER down")
    with (
        patch("app.ask_core.embedding_configured", return_value=True),
        patch(
            "app.ask_core.get_embedding_client",
            return_value=mock_embed,
        ),
        patch(
            "app.api.routes.ask.run_retrieval",
            new=AsyncMock(return_value=retrieval),
        ),
    ):
        resp = await client.post(
            f"/api/crawls/{crawl_uuid}/ask",
            json={"question": "How many courses are offered?", "limit": 10},
        )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["route"] == "global"
    assert body["answered"] is True


async def test_ask_unknown_crawl_is_404(client, mock_db_session):
    crawl_uuid = uuid.uuid4()
    result = MagicMock()
    result.scalar_one_or_none.return_value = None
    mock_db_session.execute.side_effect = [result]
    resp = await client.post(
        f"/api/crawls/{crawl_uuid}/ask", json={"question": "What is this?"}
    )
    assert resp.status_code == 404


class _FakeLLMClient:
    """Stand-in for the OpenRouter client: returns a canned reply or raises."""

    def __init__(self, reply=None, exc=None, configured=True):
        self._reply = reply
        self._exc = exc
        self._configured = configured

    @property
    def configured(self):
        return self._configured

    async def complete(self, messages, temperature=0.0, max_tokens=256, purpose="llm"):
        if self._exc is not None:
            raise self._exc
        return self._reply


async def test_ask_enriches_when_first_pass_uncovered(client, mock_db_session):
    crawl_uuid = uuid.uuid4()
    mock_db_session.execute.side_effect = [_crawl_result(crawl_uuid)]
    bare = _retrieval(
        [_result(1, "Unrelated text about something else.", rerank_score=-10.5)]
    )
    enriched = _retrieval(
        [_result(2, "We offer a full refund within 30 days.", rerank_score=0.8)]
    )
    ner_patches = _patch_ner([])
    with (
        ner_patches[0],
        ner_patches[1],
        patch(
            "app.api.routes.ask.run_retrieval",
            new=AsyncMock(return_value=bare),
        ),
        patch(
            "app.enrichment.run_retrieval",
            new=AsyncMock(return_value=enriched),
        ) as enriched_run_mock,
        patch(
            "app.enrichment.get_llm_client",
            return_value=_FakeLLMClient(reply="refund policy"),
        ),
    ):
        resp = await client.post(
            f"/api/crawls/{crawl_uuid}/ask",
            json={"question": "What is the refund policy?", "limit": 10},
        )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["answered"] is True
    assert body["verdict"] == "answered"
    assert body["answer"] == "We offer a full refund within 30 days."
    assert body["enriched"] is True
    assert body["enriched_query"] == "refund policy"
    assert enriched_run_mock.await_count == 1
    assert enriched_run_mock.await_args.args[2] == "refund policy"


async def test_ask_no_enrichment_when_llm_fails(client, mock_db_session):
    crawl_uuid = uuid.uuid4()
    mock_db_session.execute.side_effect = [_crawl_result(crawl_uuid)]
    bare = _retrieval(
        [_result(1, "Unrelated text about something else.", rerank_score=-10.5)]
    )
    ner_patches = _patch_ner([])
    with (
        ner_patches[0],
        ner_patches[1],
        patch(
            "app.api.routes.ask.run_retrieval",
            new=AsyncMock(return_value=bare),
        ),
        patch(
            "app.enrichment.run_retrieval",
            new=AsyncMock(),
        ) as enriched_run_mock,
        patch(
            "app.enrichment.get_llm_client",
            return_value=_FakeLLMClient(exc=LLMError("boom")),
        ),
    ):
        resp = await client.post(
            f"/api/crawls/{crawl_uuid}/ask",
            json={"question": "What is the refund policy?", "limit": 10},
        )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["answered"] is False
    assert body["verdict"] == "not_stated"
    assert body["answer"] == NOT_STATED_ANSWER
    assert body["enriched"] is False
    assert body["enriched_query"] is None
    assert enriched_run_mock.await_count == 0
