"""Tests for the Groq LLM client.

The client is the backend's LLM client, added to replace the regex
question splitting in multi-hop reasoning. It posts chat completions
to Groq (OpenAI-compatible), with the model and key from
configuration. The primary model is openai/gpt-oss-20b and the
fallback model is qwen/qwen3.8-27b. Both are on the Groq free tier:
RPM 10, RPD 100, TPM 8K, TPD 200K per model. Tests use an httpx
MockTransport, so no real Groq call is made.

Every failure scenario must fall back to single-hop in the caller,
so the client raises a typed error and never hides one: 401 is
LLMAuthError, 404 is retried once on the fallback model, 429 is
handled by waiting the retry-after once and trying the fallback
model, and when both models return 429 it raises
LLMRateLimitError carrying the retry-after. 503/504 are retried
with backoff, and a timeout is retried once.
"""

from __future__ import annotations

import json
from unittest.mock import patch

import httpx
import pytest

from app.llm_client import (
    LLMAuthError,
    LLMClient,
    LLMError,
    LLMRateLimitError,
    get_llm_client,
    llm_configured,
)

PRIMARY_MODEL = "openai/gpt-oss-20b"
FALLBACK_MODEL = "qwen/qwen3.8-27b"


def _transport(handler):
    return httpx.MockTransport(handler)


def _client(
    handler,
    api_key="test-key",
    model=PRIMARY_MODEL,
    fallback_model=FALLBACK_MODEL,
):
    transport = _transport(handler)
    http = httpx.AsyncClient(transport=transport, base_url="http://test")
    return LLMClient(
        base_url="http://test",
        api_key=api_key,
        model=model,
        fallback_model=fallback_model,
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


def _rate_limited_response(retry_after="0"):
    return httpx.Response(
        429,
        json={"error": {"message": "rate limited"}},
        headers={"retry-after": retry_after},
    )


async def test_complete_returns_assistant_text():
    seen = {}

    def handler(request):
        seen["body"] = json.loads(request.content.decode())
        seen["auth"] = request.headers.get("Authorization")
        return httpx.Response(200, json=_ok_payload())

    client = _client(handler)
    text = await client.complete(
        [{"role": "user", "content": "Split this."}],
        temperature=0.0,
        max_tokens=256,
    )
    assert text == '["A", "B"]'
    assert seen["body"]["model"] == PRIMARY_MODEL
    assert seen["body"]["temperature"] == 0.0
    assert seen["body"]["max_tokens"] == 256
    assert seen["auth"] == "Bearer test-key"


async def test_complete_records_ok_status_with_tokens():
    def handler(request):
        return httpx.Response(200, json=_ok_payload())

    client = _client(handler)
    await client.complete([{"role": "user", "content": "Hi"}])
    assert client.last_llm_status["status"] == "ok"
    assert client.last_llm_status["model"] == PRIMARY_MODEL
    assert client.last_llm_status["tokens"]["total"] == 15


async def test_complete_raises_auth_error_on_401():
    def handler(request):
        return httpx.Response(401, json={"error": {"message": "bad key"}})

    client = _client(handler)
    with pytest.raises(LLMAuthError):
        await client.complete([{"role": "user", "content": "Hi"}])


async def test_complete_does_not_try_fallback_on_401():
    calls = {"count": 0}

    def handler(request):
        calls["count"] += 1
        return httpx.Response(401, json={"error": {"message": "bad key"}})

    client = _client(handler)
    with pytest.raises(LLMAuthError):
        await client.complete([{"role": "user", "content": "Hi"}])
    assert calls["count"] == 1


async def test_complete_falls_back_on_429_then_succeeds():
    seen = {"models": []}

    def handler(request):
        body = json.loads(request.content.decode())
        seen["models"].append(body.get("model"))
        if body.get("model") == PRIMARY_MODEL:
            return _rate_limited_response("0")
        return httpx.Response(200, json=_ok_payload("ok"))

    client = _client(handler)
    assert await client.complete([{"role": "user", "content": "Hi"}]) == "ok"
    assert seen["models"] == [PRIMARY_MODEL, FALLBACK_MODEL]


async def test_complete_raises_rate_limit_error_when_both_429():
    calls = {"count": 0}

    def handler(request):
        calls["count"] += 1
        return _rate_limited_response("7")

    client = _client(handler)
    with pytest.raises(LLMRateLimitError) as excinfo:
        await client.complete([{"role": "user", "content": "Hi"}])
    assert excinfo.value.retry_after == 7.0
    assert calls["count"] == 2


async def test_complete_rate_limit_error_is_an_llm_error():
    def handler(request):
        return _rate_limited_response("0")

    client = _client(handler)
    with pytest.raises(LLMError):
        await client.complete([{"role": "user", "content": "Hi"}])


async def test_complete_records_rate_limited_status():
    def handler(request):
        return _rate_limited_response("12")

    client = _client(handler)
    with pytest.raises(LLMRateLimitError):
        await client.complete([{"role": "user", "content": "Hi"}])
    assert client.last_llm_status["status"] == "rate_limited"
    assert client.last_llm_status["retry_after"] == 12.0


async def test_complete_fallback_success_after_primary_429_is_ok():
    calls = {"count": 0}

    def handler(request):
        calls["count"] += 1
        if calls["count"] == 1:
            return _rate_limited_response("5")
        return httpx.Response(200, json=_ok_payload("ok"))

    client = _client(handler)
    assert await client.complete([{"role": "user", "content": "Hi"}]) == "ok"
    assert client.last_llm_status["status"] == "ok"
    assert client.last_llm_status["model"] == FALLBACK_MODEL


async def test_complete_rate_limited_status_sticks_after_later_success():
    calls = {"count": 0}

    def handler(request):
        calls["count"] += 1
        if calls["count"] <= 2:
            return _rate_limited_response("5")
        return httpx.Response(200, json=_ok_payload("ok"))

    client = _client(handler)
    with pytest.raises(LLMRateLimitError):
        await client.complete([{"role": "user", "content": "Hi"}])
    assert client.last_llm_status["status"] == "rate_limited"
    assert await client.complete([{"role": "user", "content": "Hi"}]) == "ok"
    assert client.last_llm_status["status"] == "rate_limited"
    assert client.last_llm_status["retry_after"] == 5.0


async def test_complete_falls_back_on_404_then_succeeds():
    seen = {"models": []}

    def handler(request):
        body = json.loads(request.content.decode())
        seen["models"].append(body.get("model"))
        if body.get("model") == PRIMARY_MODEL:
            return httpx.Response(404, json={"error": {"message": "no model"}})
        return httpx.Response(200, json=_ok_payload("ok"))

    client = _client(handler)
    assert await client.complete([{"role": "user", "content": "Hi"}]) == "ok"
    assert seen["models"] == [PRIMARY_MODEL, FALLBACK_MODEL]


async def test_complete_raises_when_fallback_also_404():
    def handler(request):
        return httpx.Response(404, json={"error": {"message": "no model"}})

    client = _client(handler)
    with pytest.raises(LLMError):
        await client.complete([{"role": "user", "content": "Hi"}])


async def test_complete_raises_on_empty_choices():
    def handler(request):
        return httpx.Response(200, json={"choices": []})

    client = _client(handler)
    with pytest.raises(LLMError):
        await client.complete([{"role": "user", "content": "Hi"}])


async def test_complete_retries_503_then_succeeds():
    calls = {"count": 0}

    def handler(request):
        calls["count"] += 1
        if calls["count"] == 1:
            return httpx.Response(503, json={"error": {"message": "busy"}})
        return httpx.Response(200, json=_ok_payload("ok"))

    client = _client(handler)
    assert await client.complete([{"role": "user", "content": "Hi"}]) == "ok"
    assert calls["count"] == 2


async def test_complete_raises_after_503_retries_exhausted():
    calls = {"count": 0}

    def handler(request):
        calls["count"] += 1
        return httpx.Response(503, json={"error": {"message": "busy"}})

    client = _client(handler)
    with pytest.raises(LLMError):
        await client.complete([{"role": "user", "content": "Hi"}])
    assert calls["count"] == 3


async def test_complete_retries_timeout_once_then_succeeds():
    calls = {"count": 0}

    def handler(request):
        calls["count"] += 1
        if calls["count"] == 1:
            raise httpx.TimeoutException("timed out", request=request)
        return httpx.Response(200, json=_ok_payload("ok"))

    client = _client(handler)
    assert await client.complete([{"role": "user", "content": "Hi"}]) == "ok"
    assert calls["count"] == 2


async def test_complete_raises_after_timeout_retries_exhausted():
    calls = {"count": 0}

    def handler(request):
        calls["count"] += 1
        raise httpx.TimeoutException("timed out", request=request)

    client = _client(handler)
    with pytest.raises(LLMError):
        await client.complete([{"role": "user", "content": "Hi"}])
    assert calls["count"] == 2


async def test_complete_raises_when_not_configured():
    client = _client(
        lambda request: httpx.Response(200, json=_ok_payload()), api_key=""
    )
    assert client.configured is False
    with pytest.raises(LLMError):
        await client.complete([{"role": "user", "content": "Hi"}])
    assert client.last_llm_status["status"] == "unconfigured"


def test_llm_configured_follows_settings_key():
    with patch("app.llm_client.settings") as fake_settings:
        fake_settings.GROQ_API_KEY = ""
        assert llm_configured() is False
        fake_settings.GROQ_API_KEY = "key-set"
        assert llm_configured() is True


def test_get_llm_client_uses_settings_model():
    with patch("app.llm_client.settings") as fake_settings:
        fake_settings.GROQ_API_URL = "http://groq.test"
        fake_settings.GROQ_API_KEY = "key-set"
        fake_settings.GROQ_MODEL = "model-from-settings"
        fake_settings.GROQ_FALLBACK_MODEL = "fallback-from-settings"
        client = get_llm_client()
        assert client.base_url == "http://groq.test"
        assert client.model == "model-from-settings"
        assert client.fallback_model == "fallback-from-settings"
        assert client.configured is True
