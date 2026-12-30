"""Tests for Stage 2c tracing: embedding, rerank and NER calls are
recorded as Langfuse generations with model, inputs, outputs,
latency and status, including failures with their reason code.

Tests use a recording fake Langfuse client (injected through
configure_tracing) so no real Langfuse call is made, and an httpx
MockTransport for the embedding service so no real service call is
made. Tracing is fail-open: with no client configured every call is
a no-op and the service calls work exactly as before.
"""

from __future__ import annotations

import uuid

import httpx
import pytest

from app.embedding_client import (
    EMBEDDING_MODEL,
    NER_MODEL,
    RERANK_MODEL,
    EmbeddingAuthError,
    EmbeddingClient,
    EmbeddingError,
)
from app.tracing import (
    configure_tracing,
    reset_tracing,
    set_trace_id,
)


class FakeObservation:
    """A recording stand-in for a Langfuse observation."""

    def __init__(self) -> None:
        self.ended = False

    def end(self) -> None:
        self.ended = True


class FakeLangfuse:
    """A recording stand-in for the Langfuse client."""

    def __init__(self) -> None:
        self.observations: list[dict] = []
        self.ended_observations: list[FakeObservation] = []

    def create_trace_id(self) -> str:
        return uuid.uuid4().hex

    def start_observation(self, **kwargs) -> FakeObservation:
        self.observations.append(dict(kwargs))
        observation = FakeObservation()
        self.ended_observations.append(observation)
        return observation

    def flush(self) -> None:
        pass


@pytest.fixture(autouse=True)
def _reset_tracing():
    reset_tracing()
    yield
    reset_tracing()


def _mock_client(handler) -> EmbeddingClient:
    transport = httpx.MockTransport(handler)
    http = httpx.AsyncClient(transport=transport, base_url="https://space.test")
    return EmbeddingClient(
        base_url="https://space.test", api_key="test-key", http_client=http
    )


def _tracing(fake: FakeLangfuse) -> None:
    assert configure_tracing(client=fake) is True
    set_trace_id("a" * 32)


async def test_embed_query_records_ok_generation():
    fake = FakeLangfuse()
    _tracing(fake)
    vector = [0.1] * 768
    client = _mock_client(
        lambda request: httpx.Response(
            200, json={"data": [{"embedding": vector, "index": 0}]}
        )
    )
    result = await client.embed_query("hello world")
    assert len(result) == 768
    assert len(fake.observations) == 1
    obs = fake.observations[0]
    assert obs["name"] == "embedding.embed"
    assert obs["model"] == EMBEDDING_MODEL
    assert obs["input"]["input_type"] == "query"
    assert obs["input"]["texts"] == ["hello world"]
    assert obs["output"] == {"vectors": 1, "dimensions": 768}
    assert obs["metadata"]["status"] == "ok"
    assert obs["metadata"]["latency_s"] is not None
    assert obs["trace_context"]["trace_id"] == "a" * 32
    assert fake.ended_observations[0].ended is True


async def test_embed_documents_records_one_generation_per_batch():
    fake = FakeLangfuse()
    _tracing(fake)
    vector = [0.1] * 768

    def handler(request: httpx.Request) -> httpx.Response:
        import json

        inputs = json.loads(request.content)["input"]
        return httpx.Response(
            200, json={"data": [{"embedding": vector} for _ in inputs]}
        )

    client = _mock_client(handler)
    vectors = await client.embed_documents(["text"] * 9)
    assert len(vectors) == 9
    assert len(fake.observations) == 2
    assert all(obs["name"] == "embedding.embed" for obs in fake.observations)
    assert fake.observations[0]["metadata"]["batch_size"] == 8
    assert fake.observations[1]["metadata"]["batch_size"] == 1
    assert [obs["output"]["vectors"] for obs in fake.observations] == [8, 1]


async def test_embed_auth_error_records_error_generation():
    fake = FakeLangfuse()
    _tracing(fake)
    client = _mock_client(
        lambda request: httpx.Response(401, json={})
    )
    with pytest.raises(EmbeddingAuthError):
        await client.embed_query("hello")
    assert len(fake.observations) == 1
    obs = fake.observations[0]
    assert obs["name"] == "embedding.embed"
    assert obs["model"] == EMBEDDING_MODEL
    assert obs["output"] is None
    assert obs["metadata"]["status"] == "error"
    assert obs["metadata"]["reason_code"] == "embedding_error"
    assert obs["level"] == "ERROR"


async def test_rerank_records_ok_generation():
    fake = FakeLangfuse()
    _tracing(fake)

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "data": [
                    {"index": 1, "score": 2.5},
                    {"index": 0, "score": -1.0},
                ]
            },
        )

    client = _mock_client(handler)
    scored = await client.rerank("query", ["first", "second"], top_n=2)
    assert scored == [
        {"index": 1, "score": 2.5},
        {"index": 0, "score": -1.0},
    ]
    assert len(fake.observations) == 1
    obs = fake.observations[0]
    assert obs["name"] == "rerank.rerank"
    assert obs["model"] == RERANK_MODEL
    assert obs["input"]["query"] == "query"
    assert obs["input"]["candidate_count"] == 2
    assert obs["input"]["candidates"] == ["first", "second"]
    assert obs["output"] == [
        {"index": 1, "score": 2.5},
        {"index": 0, "score": -1.0},
    ]
    assert obs["metadata"]["status"] == "ok"


async def test_rerank_too_many_tokens_records_reranker_reason():
    fake = FakeLangfuse()
    _tracing(fake)
    client = _mock_client(
        lambda request: httpx.Response(
            400, json={"error": "too_many_tokens"}
        )
    )
    with pytest.raises(EmbeddingError, match="400"):
        await client.rerank("query", ["a long candidate"])
    assert len(fake.observations) == 1
    obs = fake.observations[0]
    assert obs["name"] == "rerank.rerank"
    assert obs["metadata"]["status"] == "error"
    assert obs["metadata"]["reason_code"] == "reranker_too_many_tokens"
    assert obs["level"] == "ERROR"


async def test_rerank_other_error_records_embedding_reason():
    fake = FakeLangfuse()
    _tracing(fake)
    client = _mock_client(
        lambda request: httpx.Response(500, json={"error": "boom"})
    )
    with pytest.raises(EmbeddingError, match="500"):
        await client.rerank("query", ["candidate"])
    assert len(fake.observations) == 1
    obs = fake.observations[0]
    assert obs["metadata"]["status"] == "error"
    assert obs["metadata"]["reason_code"] == "embedding_error"


async def test_extract_names_records_ok_generation():
    fake = FakeLangfuse()
    _tracing(fake)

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
                    }
                ]
            },
        )

    client = _mock_client(handler)
    names = await client.extract_names("the Zibeh Institute of Technology")
    assert names == [
        {
            "text": "Zibeh Institute of Technology",
            "label": "ORG",
            "start": 0,
            "end": 34,
        }
    ]
    assert len(fake.observations) == 1
    obs = fake.observations[0]
    assert obs["name"] == "ner.extract"
    assert obs["model"] == NER_MODEL
    assert obs["input"] == "the Zibeh Institute of Technology"
    assert obs["output"] == names
    assert obs["metadata"]["status"] == "ok"


async def test_extract_names_error_records_error_generation():
    fake = FakeLangfuse()
    _tracing(fake)
    client = _mock_client(
        lambda request: httpx.Response(401, json={})
    )
    with pytest.raises(EmbeddingAuthError):
        await client.extract_names("some text")
    assert len(fake.observations) == 1
    obs = fake.observations[0]
    assert obs["name"] == "ner.extract"
    assert obs["metadata"]["status"] == "error"
    assert obs["metadata"]["reason_code"] == "embedding_error"


async def test_model_calls_work_with_tracing_off():
    reset_tracing()
    vector = [0.1] * 768
    client = _mock_client(
        lambda request: httpx.Response(
            200, json={"data": [{"embedding": vector, "index": 0}]}
        )
    )
    result = await client.embed_query("hello")
    assert len(result) == 768
