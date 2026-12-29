"""Tests for the Groq LLM client.

The client is the backend's first LLM client, added to replace the
regex question splitting in multi-hop reasoning. It posts chat
completions to Groq, with the model and key from configuration. Tests
use an httpx MockTransport, so no real Groq call is made.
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
    get_llm_client,
    llm_configured,
)


def _transport(handler):
    return httpx.MockTransport(handler)


def _client(handler, api_key="test-key"):
    transport = _transport(handler)
    http = httpx.AsyncClient(transport=transport, base_url="http://test")
    return LLMClient(
        base_url="http://test",
        api_key=api_key,
        model="test-model",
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
    assert seen["body"]["model"] == "test-model"
    assert seen["body"]["temperature"] == 0.0
    assert seen["body"]["max_tokens"] == 256
    assert seen["auth"] == "Bearer test-key"


async def test_complete_raises_auth_error_on_401():
    def handler(request):
        return httpx.Response(401, json={"error": {"message": "bad key"}})

    client = _client(handler)
    with pytest.raises(LLMAuthError):
        await client.complete([{"role": "user", "content": "Hi"}])


async def test_complete_raises_on_429():
    def handler(request):
        return httpx.Response(429, json={"error": {"message": "quota"}})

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


async def test_complete_raises_when_not_configured():
    client = _client(lambda request: httpx.Response(200, json=_ok_payload()),
                     api_key="")
    assert client.configured is False
    with pytest.raises(LLMError):
        await client.complete([{"role": "user", "content": "Hi"}])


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
        client = get_llm_client()
        assert client.base_url == "http://groq.test"
        assert client.model == "model-from-settings"
        assert client.configured is True
