"""Tests for Stage 2 tracing: Langfuse generations, OpenTelemetry
spans, the per-request trace id, and structured reason codes.

Tracing is fail-open by design: with no Langfuse keys configured
every tracing call is a no-op and the API works exactly as before.
Tests use a recording fake Langfuse client (injected through
configure_tracing) so no real Langfuse call is made, and an httpx
MockTransport for the LLM client so no real Groq call is made.
"""

from __future__ import annotations

import os
import re
import uuid
from unittest.mock import patch

import httpx
import pytest
import pytest_asyncio
from fastapi import Request
from httpx import ASGITransport, AsyncClient

from app import reason_codes
from app.api.app import create_app
from app.api.auth import Principal, require_authenticated_principal
from app.api.deps import get_db, get_redis
from app.llm_client import LLMClient, LLMRateLimitError
from app.tracing import (
    configure_tracing,
    current_trace_id,
    new_trace_id,
    record_generation,
    reset_tracing,
    sanitize_no_proxy,
    set_trace_id,
    trace_span,
    tracing_enabled,
)


class FakeObservation:
    """A recording stand-in for a Langfuse observation.

    The real SDK returns an observation that must be ended with
    .end() before its span is exported. This fake records whether
    .end() was called, so a test can prove the export path runs.
    """

    def __init__(self) -> None:
        self.ended = False

    def end(self) -> None:
        self.ended = True


class FakeLangfuse:
    """A recording stand-in for the Langfuse client."""

    def __init__(self) -> None:
        self.observations: list[dict] = []
        self.ended_observations: list[FakeObservation] = []
        self.flushed = False

    def create_trace_id(self) -> str:
        return uuid.uuid4().hex

    def start_observation(self, **kwargs) -> FakeObservation:
        self.observations.append(dict(kwargs))
        observation = FakeObservation()
        self.ended_observations.append(observation)
        return observation

    def flush(self) -> None:
        self.flushed = True


@pytest.fixture(autouse=True)
def _reset_tracing():
    reset_tracing()
    yield
    reset_tracing()


def test_configure_disabled_without_keys(monkeypatch):
    monkeypatch.setenv("LANGFUSE_PUBLIC_KEY", "")
    monkeypatch.setenv("LANGFUSE_SECRET_KEY", "")
    assert configure_tracing() is False
    assert tracing_enabled() is False


def test_configure_with_fake_client_enables_tracing():
    fake = FakeLangfuse()
    assert configure_tracing(client=fake) is True
    assert tracing_enabled() is True


def test_trace_id_is_32_hex_chars():
    trace_id = new_trace_id()
    assert re.fullmatch(r"[0-9a-f]{32}", trace_id)


def test_trace_id_context_round_trip():
    assert current_trace_id() is None
    set_trace_id("a" * 32)
    assert current_trace_id() == "a" * 32
    set_trace_id(None)
    assert current_trace_id() is None


def test_sanitize_no_proxy_removes_bracketed_ipv6(monkeypatch):
    monkeypatch.setenv(
        "NO_PROXY",
        "localhost,127.0.0.1,::1,[::1],198.19.0.1,[fd8b:4f84:7d32:99::1]",
    )
    sanitize_no_proxy()
    cleaned = os.environ["NO_PROXY"]
    assert "[::1]" not in cleaned
    assert "[fd8b:4f84:7d32:99::1]" not in cleaned
    assert "localhost" in cleaned
    assert "127.0.0.1" in cleaned
    assert "::1" in cleaned
    assert "198.19.0.1" in cleaned


def test_record_generation_is_noop_when_disabled():
    record_generation(
        name="llm.decompose",
        model="openai/gpt-oss-20b",
        input=[{"role": "user", "content": "hi"}],
        output="done",
        usage={"input": 1, "output": 1, "total": 2},
        latency_s=0.1,
    )


def test_record_generation_writes_observation_with_trace_id():
    fake = FakeLangfuse()
    configure_tracing(client=fake)
    set_trace_id("b" * 32)
    record_generation(
        name="llm.decompose",
        model="openai/gpt-oss-20b",
        input=[{"role": "user", "content": "hi"}],
        output="done",
        usage={"input": 10, "output": 5, "total": 15},
        latency_s=0.25,
        status="ok",
    )
    assert len(fake.observations) == 1
    obs = fake.observations[0]
    assert obs["name"] == "llm.decompose"
    assert obs["as_type"] == "generation"
    assert obs["model"] == "openai/gpt-oss-20b"
    assert obs["output"] == "done"
    assert obs["usage_details"] == {"input": 10, "output": 5, "total": 15}
    assert obs["trace_context"] == {"trace_id": "b" * 32}
    assert obs["metadata"]["status"] == "ok"
    assert obs["metadata"]["latency_s"] == 0.25


def test_record_generation_ends_observation_so_it_exports():
    fake = FakeLangfuse()
    configure_tracing(client=fake)
    set_trace_id("b" * 32)
    record_generation(
        name="llm.decompose",
        model="openai/gpt-oss-20b",
        input=[{"role": "user", "content": "hi"}],
        output="done",
        usage={"input": 10, "output": 5, "total": 15},
        latency_s=0.25,
        status="ok",
    )
    assert len(fake.ended_observations) == 1
    assert fake.ended_observations[0].ended is True


def test_record_generation_error_carries_reason_code():
    fake = FakeLangfuse()
    configure_tracing(client=fake)
    record_generation(
        name="llm.rewrite",
        model="openai/gpt-oss-20b",
        input=[{"role": "user", "content": "hi"}],
        output=None,
        usage=None,
        latency_s=0.1,
        status="error",
        reason=reason_codes.RATE_LIMITED,
    )
    obs = fake.observations[0]
    assert obs["metadata"]["status"] == "error"
    assert obs["metadata"]["reason_code"] == "rate_limited"
    assert obs["level"] == "ERROR"


def test_trace_span_is_noop_when_disabled():
    with trace_span("ask", {"crawl_id": "x"}) as span:
        assert span is None


def test_trace_span_yields_span_when_enabled():
    fake = FakeLangfuse()
    configure_tracing(client=fake)
    set_trace_id("c" * 32)
    with trace_span("ask", {"crawl_id": "x"}) as span:
        assert span is not None
        assert format(span.get_span_context().trace_id, "032x") == "c" * 32


def test_trace_span_nests_under_current_span_of_same_trace(monkeypatch):
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
        InMemorySpanExporter,
    )

    exporter = InMemorySpanExporter()
    # Default sampler (ParentBased): the outer span is exported
    # because the synthetic parent is marked sampled. With unsampled
    # flags the sampler would drop it, and no layer span would ever
    # reach Langfuse.
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    tracer = provider.get_tracer("audit_crawler")
    monkeypatch.setattr(
        "opentelemetry.trace.get_tracer", lambda name: tracer
    )
    fake = FakeLangfuse()
    configure_tracing(client=fake)
    set_trace_id("d" * 32)
    with trace_span("outer") as outer:
        assert outer is not None
        with trace_span("inner") as inner:
            assert inner is not None
    spans = exporter.get_finished_spans()
    assert len(spans) == 2
    by_name = {span.name: span for span in spans}
    assert format(by_name["outer"].context.trace_id, "032x") == "d" * 32
    assert format(by_name["inner"].context.trace_id, "032x") == "d" * 32
    assert by_name["inner"].parent.span_id == by_name["outer"].context.span_id


def test_trace_span_propagates_caller_exception(monkeypatch):
    fake = FakeLangfuse()
    configure_tracing(client=fake)
    set_trace_id("e" * 32)
    with pytest.raises(ValueError, match="boom"):
        with trace_span("ask"):
            raise ValueError("boom")


def _make_readable_span(scope_name, attributes=None):
    """A real OTel ReadableSpan with the given tracer scope name."""
    import time

    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import ReadableSpan
    from opentelemetry.sdk.util.instrumentation import InstrumentationScope
    from opentelemetry.trace import SpanContext, SpanKind

    context = SpanContext(
        trace_id=0x1234567890ABCDEF1234567890ABCDEF,
        span_id=0x1234567890ABCDEF,
        is_remote=False,
    )
    now = int(time.time() * 1e9)
    return ReadableSpan(
        name="ask",
        context=context,
        parent=None,
        resource=Resource.create({}),
        attributes=attributes or {},
        events=(),
        links=(),
        kind=SpanKind.INTERNAL,
        status=None,
        start_time=now,
        end_time=now,
        instrumentation_scope=InstrumentationScope(name=scope_name, version="1.0"),
    )


def test_should_export_span_exports_audit_crawler_layer_spans():
    from app.tracing import _should_export_span

    assert _should_export_span(_make_readable_span("audit_crawler")) is True


def test_should_export_span_keeps_langfuse_sdk_spans():
    from app.tracing import _should_export_span

    assert _should_export_span(_make_readable_span("langfuse-sdk")) is True


def test_should_export_span_keeps_gen_ai_spans():
    from app.tracing import _should_export_span

    span = _make_readable_span("some-lib", {"gen_ai.system": "groq"})
    assert _should_export_span(span) is True


def test_should_export_span_drops_unrelated_spans():
    from app.tracing import _should_export_span

    assert _should_export_span(_make_readable_span("some-other-lib")) is False


def test_build_langfuse_client_passes_export_filter(monkeypatch):
    from app import tracing

    seen: dict = {}

    class FakeLangfuseCtor:
        def __init__(self, **kwargs):
            seen.update(kwargs)

    monkeypatch.setattr("langfuse.Langfuse", FakeLangfuseCtor)
    monkeypatch.setattr(
        tracing.settings, "LANGFUSE_PUBLIC_KEY", "pk-test"
    )
    monkeypatch.setattr(
        tracing.settings, "LANGFUSE_SECRET_KEY", "sk-test"
    )
    monkeypatch.setattr(
        tracing.settings, "LANGFUSE_BASE_URL", "https://cloud.langfuse.com"
    )
    tracing._build_langfuse_client()
    assert callable(seen.get("should_export_span"))
    assert seen["should_export_span"](_make_readable_span("audit_crawler")) is True
    assert seen["should_export_span"](_make_readable_span("some-other-lib")) is False


def test_reason_codes_are_stable_strings():
    codes = [
        reason_codes.OK,
        reason_codes.LLM_UNCONFIGURED,
        reason_codes.RATE_LIMITED,
        reason_codes.LLM_ERROR,
        reason_codes.LLM_AUTH_ERROR,
        reason_codes.LLM_MODEL_NOT_FOUND,
        reason_codes.RERANKER_TOO_MANY_TOKENS,
        reason_codes.EMBEDDING_ERROR,
        reason_codes.EMBEDDING_UNCONFIGURED,
        reason_codes.GRAPH_HOP_FAILED,
        reason_codes.NOT_COVERED,
        reason_codes.ENRICHMENT_FAILED,
        reason_codes.RETRIEVAL_FAILED,
        reason_codes.CRAWL_NOT_FOUND,
        reason_codes.UNKNOWN_ERROR,
    ]
    assert all(isinstance(code, str) and code for code in codes)
    assert len(set(codes)) == len(codes)
    assert reason_codes.reason("rate_limited", "both models 429") == {
        "code": "rate_limited",
        "detail": "both models 429",
    }


def _llm_client(handler):
    transport = httpx.MockTransport(handler)
    http = httpx.AsyncClient(transport=transport, base_url="http://test")
    return LLMClient(
        base_url="http://test",
        api_key="test-key",
        model="openai/gpt-oss-20b",
        fallback_model="qwen/qwen3.8-27b",
        http_client=http,
    )


def _ok_payload(content='["A", "B"]'):
    return {
        "id": "chatcmpl-test",
        "choices": [{"message": {"role": "assistant", "content": content}}],
        "usage": {
            "prompt_tokens": 10,
            "completion_tokens": 5,
            "total_tokens": 15,
        },
    }


async def test_llm_complete_records_generation():
    fake = FakeLangfuse()
    configure_tracing(client=fake)
    set_trace_id("d" * 32)

    def handler(request):
        return httpx.Response(200, json=_ok_payload())

    client = _llm_client(handler)
    content = await client.complete(
        [{"role": "user", "content": "split this"}],
        purpose="decompose",
    )
    assert content == '["A", "B"]'
    assert len(fake.observations) == 1
    obs = fake.observations[0]
    assert obs["name"] == "llm.decompose"
    assert obs["as_type"] == "generation"
    assert obs["model"] == "openai/gpt-oss-20b"
    assert obs["output"] == '["A", "B"]'
    assert obs["usage_details"] == {"input": 10, "output": 5, "total": 15}
    assert obs["metadata"]["status"] == "ok"
    assert obs["trace_context"] == {"trace_id": "d" * 32}


async def test_llm_complete_records_rate_limit_as_error():
    fake = FakeLangfuse()
    configure_tracing(client=fake)

    def handler(request):
        return httpx.Response(
            429,
            json={"error": {"message": "rate limited"}},
            headers={"retry-after": "0"},
        )

    client = _llm_client(handler)
    with pytest.raises(LLMRateLimitError):
        await client.complete(
            [{"role": "user", "content": "split this"}],
            purpose="decompose",
        )
    assert len(fake.observations) == 1
    obs = fake.observations[0]
    assert obs["name"] == "llm.decompose"
    assert obs["metadata"]["status"] == "error"
    assert obs["metadata"]["reason_code"] == "rate_limited"
    assert obs["level"] == "ERROR"


async def test_llm_complete_records_auth_error():
    fake = FakeLangfuse()
    configure_tracing(client=fake)

    def handler(request):
        return httpx.Response(401, json={"error": {"message": "bad key"}})

    client = _llm_client(handler)
    with pytest.raises(Exception, match="401"):
        await client.complete(
            [{"role": "user", "content": "split this"}],
            purpose="rewrite",
        )
    assert len(fake.observations) == 1
    obs = fake.observations[0]
    assert obs["name"] == "llm.rewrite"
    assert obs["metadata"]["reason_code"] == "llm_auth_error"


# --- Trace id on the ask response -------------------------------------------

@pytest_asyncio.fixture
async def mock_db_session():
    from unittest.mock import AsyncMock, MagicMock

    session = AsyncMock()
    session.add = MagicMock()
    session.commit = AsyncMock()
    session.flush = AsyncMock()
    return session


@pytest_asyncio.fixture
async def test_redis():
    import fakeredis.aioredis

    client = fakeredis.aioredis.FakeRedis(decode_responses=True)
    yield client
    await client.aclose()


@pytest_asyncio.fixture
async def client(mock_db_session, test_redis):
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


async def test_ask_response_carries_trace_id(client, mock_db_session):
    from unittest.mock import AsyncMock, MagicMock

    crawl_uuid = uuid.uuid4()
    result = MagicMock()
    result.scalar_one_or_none.return_value = crawl_uuid
    mock_db_session.execute.side_effect = [result]
    retrieval = {
        "query": "q",
        "crawl_id": "x",
        "retrieval_mode": "hybrid",
        "embeddings_available": True,
        "reranked": True,
        "total_candidates": 1,
        "results": [
            {
                "chunk_id": 1,
                "page_id": 10,
                "url": "https://www.zibeh.ng/about",
                "title": "About",
                "heading_path": ["About ZIT"],
                "breadcrumb": "About ZIT",
                "snippet": "We offer 45 professional courses.",
                "start_offset": 0,
                "end_offset": 31,
                "bm25_rank": 1,
                "vector_rank": 1,
                "rrf_score": 0.01,
                "rerank_score": 0.9,
            }
        ],
    }
    with (
        patch("app.ask_core.embedding_configured", return_value=False),
        patch(
            "app.api.routes.ask.run_retrieval",
            new=AsyncMock(return_value=retrieval),
        ),
    ):
        response = await client.post(
            f"/api/crawls/{crawl_uuid}/ask",
            json={"question": "How many courses does ZIT offer?"},
        )
    assert response.status_code == 200
    body = response.json()
    assert re.fullmatch(r"[0-9a-f]{32}", body["trace_id"])
    assert response.headers["x-trace-id"] == body["trace_id"]


async def test_every_response_carries_trace_id_header(client):
    response = await client.get("/health")
    assert re.fullmatch(r"[0-9a-f]{32}", response.headers["x-trace-id"])
