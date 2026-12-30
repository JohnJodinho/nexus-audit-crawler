"""Tests for LLM enrichment on demand (Stage 5).

When a retrieval pass does not cover the question, the LLM rewrites
it into a short search query and retrieval runs once more with the
rewritten query. The answer still comes only from the retrieved
chunks. Every enrichment failure keeps the original result.
"""

from __future__ import annotations

import contextlib
import logging
from unittest.mock import AsyncMock, patch

import pytest

from app.enrichment import (
    ENRICHED_QUERY_MAX_CHARS,
    REWRITE_SYSTEM_PROMPT,
    log as enrichment_log,
    rewrite_question,
    site_name_for_crawl,
    try_enriched_retrieval,
)
from app.llm_client import LLMError


class FakeLLMClient:
    """Stand-in for the OpenRouter client: returns a canned reply or raises."""

    def __init__(self, reply=None, exc=None, configured=True):
        self._reply = reply
        self._exc = exc
        self._configured = configured
        self.calls = 0
        self.last_max_tokens = None
        self.last_messages = None

    @property
    def configured(self):
        return self._configured

    async def complete(self, messages, temperature=0.0, max_tokens=256, purpose="llm"):
        self.calls += 1
        self.last_max_tokens = max_tokens
        self.last_messages = messages
        if self._exc is not None:
            raise self._exc
        return self._reply


class _ListHandler(logging.Handler):
    """Collects log records into a list, for asserting on log output."""

    def __init__(self):
        super().__init__()
        self.records = []

    def emit(self, record):
        self.records.append(record)


@pytest.fixture
def captured_enrichment_logs():
    """Attach a list handler to the enrichment logger for one test."""
    handler = _ListHandler()
    handler.setLevel(logging.INFO)
    enrichment_log.addHandler(handler)
    try:
        yield handler.records
    finally:
        enrichment_log.removeHandler(handler)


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


async def test_rewrite_returns_llm_reply():
    client = FakeLLMClient(reply="courses offered ZIT")
    rewritten = await rewrite_question(
        "How many courses are offered?", llm_client=client
    )
    assert rewritten == "courses offered ZIT"
    assert client.calls == 1


async def test_rewrite_uses_512_token_budget():
    from app.config import settings

    assert settings.ENRICHMENT_MAX_TOKENS == 512
    client = FakeLLMClient(reply="courses offered ZIT")
    await rewrite_question("How many courses are offered?", llm_client=client)
    assert client.last_max_tokens == 512


async def test_rewrite_not_configured_returns_none_and_makes_no_call():
    client = FakeLLMClient(reply="courses offered ZIT", configured=False)
    rewritten = await rewrite_question(
        "How many courses are offered?", llm_client=client
    )
    assert rewritten is None
    assert client.calls == 0


async def test_rewrite_llm_error_returns_none():
    client = FakeLLMClient(exc=LLMError("boom"))
    rewritten = await rewrite_question(
        "How many courses are offered?", llm_client=client
    )
    assert rewritten is None


async def test_rewrite_empty_reply_returns_none():
    client = FakeLLMClient(reply="   \n  ")
    rewritten = await rewrite_question(
        "How many courses are offered?", llm_client=client
    )
    assert rewritten is None


async def test_rewrite_identical_to_question_returns_none():
    client = FakeLLMClient(reply="  How many courses are offered? ")
    rewritten = await rewrite_question(
        "how many courses are offered?", llm_client=client
    )
    assert rewritten is None


async def test_rewrite_echo_without_question_mark_returns_none():
    client = FakeLLMClient(reply="What is this business about")
    rewritten = await rewrite_question(
        "What is this business about?", llm_client=client
    )
    assert rewritten is None


async def test_rewrite_prompt_asks_for_keywords_with_example():
    client = FakeLLMClient(reply="business mission purpose")
    rewritten = await rewrite_question(
        "What is this business about?", llm_client=client
    )
    assert rewritten == "business mission purpose"
    system_message = client.last_messages[0]["content"]
    assert "keyword" in system_message
    assert "drop question words" in system_message
    assert "business mission purpose" in system_message
    assert "Use only words and concepts from the question" not in system_message


async def test_rewrite_with_site_name_names_the_site_in_the_prompt():
    client = FakeLLMClient(reply="zibeh.ng business mission purpose")
    rewritten = await rewrite_question(
        "What is this business about?",
        llm_client=client,
        site_name="zibeh.ng",
    )
    assert rewritten == "zibeh.ng business mission purpose"
    system_message = client.last_messages[0]["content"]
    assert "zibeh.ng" in system_message
    assert "may include that name" in system_message
    assert "zibeh.ng business mission purpose" in system_message
    assert "Do not add facts" in system_message
    assert "Do not answer the question" in system_message


async def test_rewrite_without_site_name_uses_base_prompt():
    client = FakeLLMClient(reply="business mission purpose")
    rewritten = await rewrite_question(
        "What is this business about?", llm_client=client
    )
    assert rewritten == "business mission purpose"
    assert client.last_messages[0]["content"] == REWRITE_SYSTEM_PROMPT


async def test_rewrite_echo_still_rejected_with_site_name():
    client = FakeLLMClient(reply="What is this business about")
    rewritten = await rewrite_question(
        "What is this business about?",
        llm_client=client,
        site_name="zibeh.ng",
    )
    assert rewritten is None


async def test_rewrite_success_logs_the_rewritten_query(
    captured_enrichment_logs,
):
    client = FakeLLMClient(reply="business mission purpose")
    rewritten = await rewrite_question(
        "What is this business about?", llm_client=client
    )
    assert rewritten == "business mission purpose"
    infos = [
        r
        for r in captured_enrichment_logs
        if r.levelno == logging.INFO and "Rewrote question" in r.getMessage()
    ]
    assert len(infos) == 1
    assert "business mission purpose" in infos[0].getMessage()


async def test_non_covering_enriched_retrieval_logs(
    captured_enrichment_logs,
):
    db = AsyncMock()
    bare = _retrieval(
        [_result(1, "Unrelated text.", rerank_score=-10.5)]
    )
    client = FakeLLMClient(reply="business mission purpose")
    with patch(
        "app.enrichment.run_retrieval",
        new=AsyncMock(return_value=bare),
    ):
        retrieval, query = await try_enriched_retrieval(
            db, "crawl-id", "What is this business about?", 10, True,
            llm_client=client,
        )
    assert retrieval is None
    assert query is None
    infos = [
        r
        for r in captured_enrichment_logs
        if r.levelno == logging.INFO and "did not cover" in r.getMessage()
    ]
    assert len(infos) == 1
    assert "business mission purpose" in infos[0].getMessage()


async def test_rewrite_takes_first_line():
    client = FakeLLMClient(reply="refund policy\nSome extra line here")
    rewritten = await rewrite_question(
        "What is the refund policy?", llm_client=client
    )
    assert rewritten == "refund policy"


async def test_rewrite_too_long_returns_none():
    client = FakeLLMClient(reply="x" * (ENRICHED_QUERY_MAX_CHARS + 1))
    rewritten = await rewrite_question(
        "What is the refund policy?", llm_client=client
    )
    assert rewritten is None


async def test_rewrite_empty_question_returns_none():
    client = FakeLLMClient(reply="refund policy")
    rewritten = await rewrite_question("   ", llm_client=client)
    assert rewritten is None
    assert client.calls == 0


async def test_try_enriched_retrieval_uses_covering_pass():
    db = AsyncMock()
    covered = _retrieval(
        [_result(1, "We offer a full refund.", rerank_score=0.9)]
    )
    client = FakeLLMClient(reply="refund policy")
    with patch(
        "app.enrichment.run_retrieval",
        new=AsyncMock(return_value=covered),
    ) as run_mock:
        retrieval, query = await try_enriched_retrieval(
            db, "crawl-id", "What is the refund policy?", 10, True,
            llm_client=client,
        )
    assert retrieval is covered
    assert query == "refund policy"
    assert run_mock.await_count == 1
    assert run_mock.await_args.args[2] == "refund policy"


class _SpanRecorder:
    """Records the names of spans opened through a patched trace_span."""

    def __init__(self) -> None:
        self.names: list[str] = []

    @contextlib.contextmanager
    def span(self, name, attributes=None):
        self.names.append(name)
        yield None


async def test_try_enriched_retrieval_opens_enrichment_span():
    db = AsyncMock()
    covered = _retrieval(
        [_result(1, "We offer a full refund.", rerank_score=0.9)]
    )
    client = FakeLLMClient(reply="refund policy")
    recorder = _SpanRecorder()
    with (
        patch(
            "app.enrichment.run_retrieval",
            new=AsyncMock(return_value=covered),
        ),
        patch("app.enrichment.trace_span", new=recorder.span),
    ):
        retrieval, query = await try_enriched_retrieval(
            db, "crawl-id", "What is the refund policy?", 10, True,
            llm_client=client,
        )
    assert retrieval is covered
    assert query == "refund policy"
    assert recorder.names == ["enrichment"]


async def test_try_enriched_retrieval_none_when_pass_does_not_cover():
    db = AsyncMock()
    bare = _retrieval(
        [_result(1, "Unrelated text.", rerank_score=-10.5)]
    )
    client = FakeLLMClient(reply="refund policy")
    with patch(
        "app.enrichment.run_retrieval",
        new=AsyncMock(return_value=bare),
    ):
        retrieval, query = await try_enriched_retrieval(
            db, "crawl-id", "What is the refund policy?", 10, True,
            llm_client=client,
        )
    assert retrieval is None
    assert query is None


async def test_try_enriched_retrieval_no_retrieval_when_llm_unconfigured():
    db = AsyncMock()
    client = FakeLLMClient(reply="refund policy", configured=False)
    with patch(
        "app.enrichment.run_retrieval",
        new=AsyncMock(),
    ) as run_mock:
        retrieval, query = await try_enriched_retrieval(
            db, "crawl-id", "What is the refund policy?", 10, True,
            llm_client=client,
        )
    assert retrieval is None
    assert query is None
    assert run_mock.await_count == 0


async def test_try_enriched_retrieval_none_when_llm_fails():
    db = AsyncMock()
    client = FakeLLMClient(exc=LLMError("boom"))
    with patch(
        "app.enrichment.run_retrieval",
        new=AsyncMock(),
    ) as run_mock:
        retrieval, query = await try_enriched_retrieval(
            db, "crawl-id", "What is the refund policy?", 10, True,
            llm_client=client,
        )
    assert retrieval is None
    assert query is None
    assert run_mock.await_count == 0


async def test_try_enriched_retrieval_passes_site_name_to_rewrite():
    db = AsyncMock()
    covered = _retrieval(
        [_result(1, "We offer a full refund.", rerank_score=0.9)]
    )
    client = FakeLLMClient(reply="zibeh.ng refund policy")
    with patch(
        "app.enrichment.run_retrieval",
        new=AsyncMock(return_value=covered),
    ):
        retrieval, query = await try_enriched_retrieval(
            db,
            "crawl-id",
            "What is the refund policy?",
            10,
            True,
            llm_client=client,
            site_name="zibeh.ng",
        )
    assert retrieval is covered
    assert query == "zibeh.ng refund policy"
    assert "zibeh.ng" in client.last_messages[0]["content"]


class _FakeScalarResult:
    """A stand-in for a SQLAlchemy result with one scalar value."""

    def __init__(self, value):
        self._value = value

    def scalar_one_or_none(self):
        return self._value


async def test_site_name_for_crawl_returns_domain():
    db = AsyncMock()
    db.execute.return_value = _FakeScalarResult("zibeh.ng")
    assert await site_name_for_crawl(db, "crawl-id") == "zibeh.ng"


async def test_site_name_for_crawl_strips_www():
    db = AsyncMock()
    db.execute.return_value = _FakeScalarResult("www.zibeh.ng")
    assert await site_name_for_crawl(db, "crawl-id") == "zibeh.ng"


async def test_site_name_for_crawl_none_when_missing():
    db = AsyncMock()
    db.execute.return_value = _FakeScalarResult(None)
    assert await site_name_for_crawl(db, "crawl-id") is None


async def test_site_name_for_crawl_none_when_db_fails():
    db = AsyncMock()
    db.execute.side_effect = Exception("boom")
    assert await site_name_for_crawl(db, "crawl-id") is None
