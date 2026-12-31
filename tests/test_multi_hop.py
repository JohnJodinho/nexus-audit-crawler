"""Tests for multi-hop reasoning on the ask endpoint.

Multi-hop answers a compound question by bounded decomposition into
at most 3 hops, each with its own retrieval, coverage check and
citations, plus a graph hop for people or role sub-questions. The
answer is the per-hop answers joined, with a citation per claim.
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
from app.api.routes.ask import NOT_STATED_ANSWER
from app.llm_client import LLMError
from app.models.schema import Page, PageChunk
from app.multi_hop import (
    MAX_HOPS,
    MULTI_HOP_CHUNK_BUDGET,
    _graph_answer,
    decompose_question,
    is_people_role_question,
    run_multi_hop,
)


class FakeLLMClient:
    """Stand-in for the Groq client: returns a canned reply or raises."""

    def __init__(
        self, reply=None, exc=None, configured=True, last_llm_status=None
    ):
        self._reply = reply
        self._exc = exc
        self._configured = configured
        self.last_llm_status = (
            last_llm_status
            if last_llm_status is not None
            else {"status": "ok"}
        )

    @property
    def configured(self):
        return self._configured

    async def complete(self, messages, temperature=0.0, max_tokens=256, purpose="llm"):
        if self._exc is not None:
            raise self._exc
        return self._reply


def _fake_split(sub_questions):
    """A fake client that returns the given sub-questions as JSON."""
    import json

    return FakeLLMClient(reply=json.dumps(sub_questions))


class _SpanRecorder:
    """Records the names of spans opened through a patched trace_span."""

    def __init__(self) -> None:
        self.names: list[str] = []

    @contextlib.contextmanager
    def span(self, name, attributes=None):
        self.names.append(name)
        yield None


async def test_multi_hop_opens_layer_spans(mock_db_session):
    crawl_uuid = uuid.uuid4()
    first = _retrieval(
        [_result(1, "We are a technology institute.", rerank_score=0.9)]
    )
    second = _retrieval(
        [_result(2, "Ada Lovelace leads the programme.", rerank_score=0.8)]
    )
    ner = AsyncMock(side_effect=[[], [{"text": "Ada Lovelace", "label": "PERSON"}]])
    run_mock = AsyncMock(side_effect=[first, second])
    recorder = _SpanRecorder()
    with (
        patch("app.multi_hop._named_entities", new=ner),
        patch("app.multi_hop.run_retrieval", new=run_mock),
        patch(
            "app.multi_hop.graph_people",
            new=AsyncMock(return_value=[]),
        ),
        patch("app.multi_hop.trace_span", new=recorder.span),
    ):
        result = await run_multi_hop(
            mock_db_session,
            crawl_uuid,
            "What is this business about, and who leads the programme?",
            10,
            llm_client=_fake_split(
                ["What is this business about", "who leads the programme"]
            ),
        )
    assert result["verdict"] == "answered"
    assert recorder.names == [
        "multi_hop",
        "multi_hop.decompose",
        "multi_hop.graph",
    ]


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


def _result(chunk_id, snippet, rerank_score=None):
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
        "bm25_rank": 1,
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


async def test_decompose_llm_splits_compound():
    client = _fake_split(
        ["What is this business about", "who are the key decision makers"]
    )
    clauses = await decompose_question(
        "What is this business about, and who are the key decision makers?",
        client,
    )
    assert clauses == [
        "What is this business about",
        "who are the key decision makers",
    ]


async def test_decompose_llm_single_question_is_one_hop():
    client = _fake_split(["How many courses are offered?"])
    assert await decompose_question("How many courses are offered?", client) == [
        "How many courses are offered?"
    ]


async def test_decompose_llm_caps_at_max_hops():
    client = _fake_split(["One", "Two", "Three", "Four", "Five"])
    clauses = await decompose_question("One? Two? Three? Four? Five?", client)
    assert len(clauses) == MAX_HOPS
    assert MAX_HOPS == 3


async def test_decompose_llm_failure_falls_back_to_single_hop():
    client = FakeLLMClient(exc=LLMError("LLM down"))
    question = "What is this business about, and who leads it?"
    assert await decompose_question(question, client) == [question]


async def test_decompose_llm_garbage_reply_falls_back_to_single_hop():
    client = FakeLLMClient(reply="not a list at all")
    question = "What is this business about, and who leads it?"
    assert await decompose_question(question, client) == [question]


async def test_decompose_llm_empty_list_falls_back_to_single_hop():
    client = FakeLLMClient(reply="[]")
    question = "What is this business about, and who leads it?"
    assert await decompose_question(question, client) == [question]


async def test_decompose_llm_not_configured_falls_back_to_single_hop():
    client = FakeLLMClient(reply='["A", "B"]', configured=False)
    question = "What is this business about, and who leads it?"
    assert await decompose_question(question, client) == [question]


async def test_decompose_llm_code_fence_reply_is_parsed():
    client = FakeLLMClient(reply='```json\n["A", "B"]\n```')
    assert await decompose_question("A and B?", client) == ["A", "B"]


async def test_decompose_empty_question_is_no_hops():
    client = _fake_split(["never used"])
    assert await decompose_question("", client) == []


def test_is_people_role_question_person_entity():
    assert (
        is_people_role_question(
            "Who leads the programme?",
            [{"text": "Ada Lovelace", "label": "PERSON"}],
        )
        is True
    )


def test_is_people_role_question_decision_makers():
    assert (
        is_people_role_question("who are the key decision makers?", [])
        is True
    )


def test_is_people_role_question_role_word():
    assert (
        is_people_role_question("Who is the managing director?", []) is True
    )


def test_is_people_role_question_global_is_false():
    assert (
        is_people_role_question("How many courses are offered?", [])
        is False
    )


def test_graph_answer_names_person_role_and_org():
    people = [
        {"person": "Ada Lovelace", "role": "Managing Director", "org": "ZIT"},
        {"person": "Alan Turing", "role": "Head of Engineering", "org": "ZIT"},
    ]
    assert _graph_answer(people) == (
        "Ada Lovelace, Managing Director of ZIT; "
        "Alan Turing, Head of Engineering of ZIT"
    )


def test_graph_answer_role_without_org():
    people = [{"person": "Ada Lovelace", "role": "Founder", "org": ""}]
    assert _graph_answer(people) == "Ada Lovelace, Founder"


async def test_multi_hop_two_clauses_both_answered(mock_db_session):
    crawl_uuid = uuid.uuid4()
    first = _retrieval(
        [_result(1, "We are a technology institute.", rerank_score=0.9)]
    )
    second = _retrieval(
        [_result(2, "Ada Lovelace leads the programme.", rerank_score=0.8)]
    )
    ner = AsyncMock(side_effect=[[], [{"text": "Ada Lovelace", "label": "PERSON"}]])
    run_mock = AsyncMock(side_effect=[first, second])
    with (
        patch("app.multi_hop._named_entities", new=ner),
        patch("app.multi_hop.run_retrieval", new=run_mock),
        patch(
            "app.multi_hop.graph_people",
            new=AsyncMock(return_value=[]),
        ),
    ):
        result = await run_multi_hop(
            mock_db_session,
            crawl_uuid,
            "What is this business about, and who leads the programme?",
            10,
            llm_client=_fake_split(
                ["What is this business about", "who leads the programme"]
            ),
        )
    assert result["multi_hop"] is True
    assert result["route"] == "multi_hop"
    assert result["verdict"] == "answered"
    assert result["answered"] is True
    assert len(result["hops"]) == 2
    assert result["hops"][0]["route"] == "global"
    assert result["hops"][1]["route"] == "local"
    assert result["hops"][0]["answered"] is True
    assert result["hops"][1]["answered"] is True
    assert "technology institute" in result["answer"]
    assert "Ada Lovelace leads" in result["answer"]
    assert len(result["evidence"]) == 2
    assert result["evidence"][0]["chunk_id"] == 1
    assert result["evidence"][1]["chunk_id"] == 2
    # Per-hop chunk budget is the fixed constant, not the request limit.
    for call in run_mock.await_args_list:
        assert call.args[3] == MULTI_HOP_CHUNK_BUDGET
    assert MULTI_HOP_CHUNK_BUDGET == 5


async def test_multi_hop_partial_when_one_hop_uncovered(mock_db_session):
    crawl_uuid = uuid.uuid4()
    covered = _retrieval(
        [_result(1, "We are a technology institute.", rerank_score=0.9)]
    )
    bare = _retrieval(
        [_result(2, "Unrelated text.", rerank_score=-10.5)]
    )
    ner = AsyncMock(side_effect=[[], []])
    run_mock = AsyncMock(side_effect=[covered, bare])
    with (
        patch("app.multi_hop._named_entities", new=ner),
        patch("app.multi_hop.run_retrieval", new=run_mock),
        patch(
            "app.multi_hop.graph_people",
            new=AsyncMock(return_value=[]),
        ),
    ):
        result = await run_multi_hop(
            mock_db_session,
            crawl_uuid,
            "What is this business about, and what is the refund policy?",
            10,
            llm_client=_fake_split(
                ["What is this business about", "what is the refund policy"]
            ),
        )
    assert result["verdict"] == "partial"
    assert result["answered"] is True
    assert result["hops"][0]["answered"] is True
    assert result["hops"][1]["answered"] is False
    assert result["hops"][1]["answer"] == NOT_STATED_ANSWER
    assert "reason" not in result["hops"][0]
    assert result["hops"][1]["reason"]["code"] == "not_covered"
    assert result["reason"]["code"] == "not_covered"


async def test_multi_hop_not_stated_when_nothing_covered(mock_db_session):
    crawl_uuid = uuid.uuid4()
    bare = _retrieval(
        [_result(1, "Unrelated text.", rerank_score=-10.5)]
    )
    ner = AsyncMock(return_value=[])
    run_mock = AsyncMock(return_value=bare)
    with (
        patch("app.multi_hop._named_entities", new=ner),
        patch("app.multi_hop.run_retrieval", new=run_mock),
        patch(
            "app.multi_hop.graph_people",
            new=AsyncMock(return_value=[]),
        ),
    ):
        result = await run_multi_hop(
            mock_db_session, crawl_uuid, "What is the refund policy?", 10,
            llm_client=_fake_split(["What is the refund policy?"]),
        )
    assert result["verdict"] == "not_stated"
    assert result["answered"] is False
    assert result["answer"] == NOT_STATED_ANSWER
    assert result["hops"][0]["reason"]["code"] == "not_covered"
    assert result["reason"]["code"] == "not_covered"


async def test_multi_hop_graph_hop_names_people_with_roles(mock_db_session):
    crawl_uuid = uuid.uuid4()
    retrieval = _retrieval(
        [_result(1, "Our team leads the institute.", rerank_score=0.7)]
    )
    ner = AsyncMock(return_value=[])
    run_mock = AsyncMock(return_value=retrieval)
    graph_rows = [
        {
            "person": "Ada Lovelace",
            "role": "Managing Director",
            "org": "ZIT",
            "chunk_id": 5,
            "page_id": 10,
            "url": "https://www.zibeh.ng/team",
            "title": "Team",
            "heading_path": ["Team"],
            "snippet": "Ada Lovelace, Managing Director",
        }
    ]
    with (
        patch("app.multi_hop._named_entities", new=ner),
        patch("app.multi_hop.run_retrieval", new=run_mock),
        patch(
            "app.multi_hop.graph_people",
            new=AsyncMock(return_value=graph_rows),
        ),
    ):
        result = await run_multi_hop(
            mock_db_session,
            crawl_uuid,
            "Who are the key decision makers?",
            10,
            llm_client=_fake_split(["Who are the key decision makers?"]),
        )
    assert len(result["hops"]) == 1
    hop = result["hops"][0]
    assert hop["answered"] is True
    assert hop["graph_people"] == [
        {"person": "Ada Lovelace", "role": "Managing Director", "org": "ZIT"}
    ]
    assert "Ada Lovelace, Managing Director of ZIT" in result["answer"]
    # The graph chunk is cited alongside the retrieval chunk.
    chunk_ids = [item["chunk_id"] for item in result["evidence"]]
    assert 1 in chunk_ids
    assert 5 in chunk_ids


async def test_multi_hop_graph_failure_does_not_fail_hop(mock_db_session):
    crawl_uuid = uuid.uuid4()
    retrieval = _retrieval(
        [_result(1, "Our team leads the institute.", rerank_score=0.7)]
    )
    ner = AsyncMock(return_value=[])
    run_mock = AsyncMock(return_value=retrieval)
    graph_mock = AsyncMock(side_effect=RuntimeError("graph down"))
    with (
        patch("app.multi_hop._named_entities", new=ner),
        patch("app.multi_hop.run_retrieval", new=run_mock),
        patch("app.multi_hop.graph_people", new=graph_mock),
    ):
        result = await run_multi_hop(
            mock_db_session,
            crawl_uuid,
            "Who are the key decision makers?",
            10,
            llm_client=_fake_split(["Who are the key decision makers?"]),
        )
    assert result["hops"][0]["answered"] is True
    assert result["hops"][0]["graph_people"] == []
    assert result["hops"][0]["reason"]["code"] == "graph_hop_failed"
    assert result["reason"]["code"] == "graph_hop_failed"


async def test_multi_hop_rate_limited_llm_carries_reason(mock_db_session):
    crawl_uuid = uuid.uuid4()
    retrieval = _retrieval(
        [_result(1, "We are a technology institute.", rerank_score=0.9)]
    )
    ner = AsyncMock(return_value=[])
    run_mock = AsyncMock(return_value=retrieval)
    fake_llm = FakeLLMClient(
        exc=LLMError("LLM rate limited the request (429) on both models."),
        last_llm_status={"status": "rate_limited", "retry_after": 5},
    )
    with (
        patch("app.multi_hop._named_entities", new=ner),
        patch("app.multi_hop.run_retrieval", new=run_mock),
        patch(
            "app.multi_hop.graph_people",
            new=AsyncMock(return_value=[]),
        ),
    ):
        result = await run_multi_hop(
            mock_db_session,
            crawl_uuid,
            "What is this business about, and who leads the programme?",
            10,
            llm_client=fake_llm,
        )
    # The split failed, so the whole question is one hop, but the hop
    # itself is answered by retrieval. The top-level reason still names
    # the LLM failure, because the decomposition leg failed.
    assert result["verdict"] == "answered"
    assert len(result["hops"]) == 1
    assert "reason" not in result["hops"][0]
    assert result["reason"]["code"] == "rate_limited"
    assert result["reason"]["detail"] == (
        "Both models rate limited, retry after 5s."
    )
    assert result["llm_status"]["status"] == "rate_limited"


async def test_multi_hop_local_fallback_to_both(mock_db_session):
    crawl_uuid = uuid.uuid4()
    bare = _retrieval([_result(1, "Unrelated text.", rerank_score=-10.5)])
    focused = _retrieval(
        [_result(2, "ZIT partners with GIZ.", rerank_score=0.7)]
    )
    ner = AsyncMock(return_value=[{"text": "ZIT", "label": "ORG"}])
    run_mock = AsyncMock(side_effect=[bare, focused])
    with (
        patch("app.multi_hop._named_entities", new=ner),
        patch("app.multi_hop.run_retrieval", new=run_mock),
        patch(
            "app.multi_hop.graph_people",
            new=AsyncMock(return_value=[]),
        ),
    ):
        result = await run_multi_hop(
            mock_db_session, crawl_uuid, "Who are ZIT's partners?", 10,
            llm_client=_fake_split(["Who are ZIT's partners?"]),
        )
    assert result["hops"][0]["route"] == "both"
    assert result["hops"][0]["answered"] is True
    assert run_mock.await_count == 2


async def test_multi_hop_llm_failure_falls_back_to_single_hop(
    mock_db_session,
):
    crawl_uuid = uuid.uuid4()
    retrieval = _retrieval(
        [_result(1, "We are a technology institute.", rerank_score=0.9)]
    )
    ner = AsyncMock(return_value=[])
    run_mock = AsyncMock(return_value=retrieval)
    with (
        patch("app.multi_hop._named_entities", new=ner),
        patch("app.multi_hop.run_retrieval", new=run_mock),
        patch(
            "app.multi_hop.graph_people",
            new=AsyncMock(return_value=[]),
        ),
    ):
        result = await run_multi_hop(
            mock_db_session,
            crawl_uuid,
            "What is this business about, and who leads the programme?",
            10,
            llm_client=FakeLLMClient(exc=LLMError("LLM down")),
        )
    assert len(result["hops"]) == 1
    assert (
        result["hops"][0]["sub_question"]
        == "What is this business about, and who leads the programme?"
    )
    assert result["verdict"] == "answered"
    assert "technology institute" in result["answer"]


async def test_ask_multi_hop_flag_returns_multi_hop_shape(
    client, mock_db_session
):
    crawl_uuid = uuid.uuid4()
    mock_db_session.execute.side_effect = [_crawl_result(crawl_uuid)]
    payload = {
        "question": "What is this business about?",
        "crawl_id": str(crawl_uuid),
        "multi_hop": True,
        "route": "multi_hop",
        "named_entities": [],
        "hops": [
            {
                "hop": 1,
                "sub_question": "What is this business about",
                "route": "global",
                "named_entities": [],
                "answered": True,
                "verdict": "answered",
                "answer": "We are a technology institute.",
                "evidence": [],
                "graph_people": [],
            }
        ],
        "answered": True,
        "verdict": "answered",
        "answer": "We are a technology institute.",
        "evidence": [],
        "retrieval_mode": "hybrid",
        "embeddings_available": True,
        "reranked": True,
    }
    with patch(
        "app.api.routes.ask.run_multi_hop",
        new=AsyncMock(return_value=payload),
    ):
        resp = await client.post(
            f"/api/crawls/{crawl_uuid}/ask",
            json={
                "question": "What is this business about?",
                "multi_hop": True,
            },
        )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["multi_hop"] is True
    assert body["route"] == "multi_hop"
    assert len(body["hops"]) == 1
    assert body["hops"][0]["sub_question"] == "What is this business about"


async def test_multi_hop_hop_enriched_when_uncovered(mock_db_session):
    crawl_uuid = uuid.uuid4()
    bare = _retrieval(
        [_result(1, "Unrelated text.", rerank_score=-10.5)]
    )
    enriched = _retrieval(
        [_result(2, "We offer a full refund within 30 days.", rerank_score=0.8)]
    )
    ner = AsyncMock(return_value=[])
    with (
        patch("app.multi_hop._named_entities", new=ner),
        patch(
            "app.multi_hop.run_retrieval",
            new=AsyncMock(return_value=bare),
        ),
        patch(
            "app.enrichment.run_retrieval",
            new=AsyncMock(return_value=enriched),
        ),
        patch(
            "app.multi_hop.graph_people",
            new=AsyncMock(return_value=[]),
        ),
        patch(
            "app.enrichment.get_llm_client",
            return_value=FakeLLMClient(reply="refund policy"),
        ),
    ):
        result = await run_multi_hop(
            mock_db_session,
            crawl_uuid,
            "What is the refund policy?",
            10,
            llm_client=_fake_split(["What is the refund policy?"]),
        )
    assert result["verdict"] == "answered"
    assert result["answered"] is True
    assert result["enriched"] is True
    assert len(result["hops"]) == 1
    assert result["hops"][0]["answered"] is True
    assert result["hops"][0]["enriched"] is True
    assert result["hops"][0]["enriched_query"] == "refund policy"
    assert result["hops"][0]["answer"] == "We offer a full refund within 30 days."


async def test_multi_hop_enriched_query_names_the_site(mock_db_session):
    crawl_uuid = uuid.uuid4()
    bare = _retrieval(
        [_result(1, "Unrelated text.", rerank_score=-10.5)]
    )
    enriched = _retrieval(
        [_result(2, "ZIT is a technology institute.", rerank_score=6.9)]
    )
    ner = AsyncMock(return_value=[])
    with (
        patch("app.multi_hop._named_entities", new=ner),
        patch(
            "app.multi_hop.run_retrieval",
            new=AsyncMock(return_value=bare),
        ),
        patch(
            "app.enrichment.run_retrieval",
            new=AsyncMock(return_value=enriched),
        ),
        patch(
            "app.multi_hop.graph_people",
            new=AsyncMock(return_value=[]),
        ),
        patch(
            "app.enrichment.get_llm_client",
            return_value=FakeLLMClient(
                reply="zibeh.ng business mission purpose"
            ),
        ),
    ):
        result = await run_multi_hop(
            mock_db_session,
            crawl_uuid,
            "What is this business about?",
            10,
            llm_client=_fake_split(["What is this business about?"]),
            site_name="zibeh.ng",
        )
    assert result["verdict"] == "answered"
    assert result["enriched"] is True
    assert len(result["hops"]) == 1
    assert result["hops"][0]["enriched"] is True
    assert (
        result["hops"][0]["enriched_query"]
        == "zibeh.ng business mission purpose"
    )
