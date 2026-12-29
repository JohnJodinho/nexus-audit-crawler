"""Tests for the OpenRouter LLM client.

The client is the backend's LLM client, added to replace the regex
question splitting in multi-hop reasoning. It posts chat completions
to OpenRouter (OpenAI-compatible), with the model and key from
configuration. Free tier models only: the primary model is
z-ai/glm-5.3:free and the fallback model is
google/gemma-4-31b-it:free. Tests use an httpx MockTransport, so no
real OpenRouter call is made.

Every failure scenario must fall back to single-hop in the caller,
so the client raises a typed error and never hides one: 401 is
LLMAuthError, 402 is LLMPaymentError, 404 is retried once on the
fallback model, 429 and 503/504 are retried with backoff, and a
timeout is retried once.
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
    LLMPaymentError,
    get_llm_client,
    llm_configured,
)

PRIMARY_MODEL = "z-ai/glm-5.3:free"
FALLBACK_MODEL = "google/gemma-4-31b-it:free"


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
    }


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


async def test_complete_raises_payment_error_on_402():
    def handler(request):
        return httpx.Response(
            402, json={"error": {"message": "insufficient credits"}}
        )

    client = _client(handler)
    with pytest.raises(LLMPaymentError):
        await client.complete([{"role": "user", "content": "Hi"}])


async def test_complete_does_not_try_fallback_on_402():
    calls = {"count": 0}

    def handler(request):
        calls["count"] += 1
        return httpx.Response(
            402, json={"error": {"message": "insufficient credits"}}
        )

    client = _client(handler)
    with pytest.raises(LLMPaymentError):
        await client.complete([{"role": "user", "content": "Hi"}])
    assert calls["count"] == 1


async def test_complete_retries_429_then_succeeds():
    calls = {"count": 0}

    def handler(request):
        calls["count"] += 1
        if calls["count"] == 1:
            return httpx.Response(429, json={"error": {"message": "slow down"}})
        return httpx.Response(200, json=_ok_payload("ok"))

    client = _client(handler)
    assert await client.complete([{"role": "user", "content": "Hi"}]) == "ok"
    assert calls["count"] == 2


async def test_complete_raises_after_429_retries_exhausted():
    calls = {"count": 0}

    def handler(request):
        calls["count"] += 1
        return httpx.Response(429, json={"error": {"message": "slow down"}})

    client = _client(handler)
    with pytest.raises(LLMError):
        await client.complete([{"role": "user", "content": "Hi"}])
    assert calls["count"] == 3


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


def test_llm_configured_follows_settings_key():
    with patch("app.llm_client.settings") as fake_settings:
        fake_settings.OPENROUTER_API_KEY = ""
        assert llm_configured() is False
        fake_settings.OPENROUTER_API_KEY = "key-set"
        assert llm_configured() is True


def test_get_llm_client_uses_settings_model():
    with patch("app.llm_client.settings") as fake_settings:
        fake_settings.OPENROUTER_API_URL = "http://openrouter.test"
        fake_settings.OPENROUTER_API_KEY = "key-set"
        fake_settings.OPENROUTER_MODEL = "model-from-settings"
        fake_settings.OPENROUTER_FALLBACK_MODEL = "fallback-from-settings"
        client = get_llm_client()
        assert client.base_url == "http://openrouter.test"
        assert client.model == "model-from-settings"
        assert client.fallback_model == "fallback-from-settings"
        assert client.configured is True
