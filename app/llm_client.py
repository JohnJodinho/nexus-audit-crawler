"""Client for the LLM (Groq chat completions).

This is the backend's first LLM client. It was added to replace the
regex question splitting in multi-hop reasoning, which John rejected:
a regex split is a prototype that works as a demo and fails in the
real world. The LLM does the splitting; it never writes the answer.
The answer still comes only from the retrieved chunks.

Contract (Groq OpenAI-compatible chat completions):
- POST {GROQ_API_URL}/chat/completions, Bearer key auth.
- Body: {"model", "messages", "temperature", "max_tokens"}.
- Reply: {"choices": [{"message": {"role": "assistant",
  "content": "..."}}]}.

The model and key come from configuration (env vars) only, never
hard-coded, never printed or logged. When the key is not set the
client is unconfigured and callers fall back to single-hop: the
whole question is one sub-question, the Phase 3 behaviour.

Retries cover 503/504 only. A 401 is a loud failure (the key is
wrong or missing) and a 429 is a loud failure (quota), because
retrying cannot fix either and the caller falls back instead.
"""

from __future__ import annotations

import asyncio
import logging
import os
import ssl
from typing import Any

import httpx

from app.config import settings

log = logging.getLogger("audit_crawler.llm")

GROQ_DEFAULT_MODEL = "llama-3.3-70b-versatile"
LLM_TIMEOUT_S = 30.0
LLM_MAX_RETRIES = 2
RETRY_STATUSES = (503, 504)


class LLMError(RuntimeError):
    """The LLM returned an error or a bad payload."""


class LLMAuthError(LLMError):
    """The LLM rejected the key (401). Fix the key."""


def llm_configured() -> bool:
    """True when a Groq API key is set."""
    return bool(settings.GROQ_API_KEY)


class LLMClient:
    """Async client for Groq chat completions."""

    def __init__(
        self,
        base_url: str | None = None,
        api_key: str | None = None,
        model: str | None = None,
        http_client: httpx.AsyncClient | None = None,
        timeout_s: float = LLM_TIMEOUT_S,
    ) -> None:
        self.base_url = (base_url or settings.GROQ_API_URL).rstrip("/")
        self.api_key = api_key if api_key is not None else settings.GROQ_API_KEY
        self.model = model or settings.GROQ_MODEL
        self._client = http_client
        self._timeout_s = timeout_s

    @property
    def configured(self) -> bool:
        """True when a key is set, so a call can be attempted."""
        return bool(self.api_key)

    def _headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self.api_key}"}

    async def _post(self, payload: dict[str, Any]) -> dict[str, Any]:
        if not self.configured:
            raise LLMError(
                "LLM is not configured: set GROQ_API_KEY."
            )
        # The proxy is taken from the environment explicitly instead of
        # trusting it: httpx chokes on this VM's NO_PROXY list (IPv6
        # literals) when trust_env is on, and a direct connection is
        # blocked at the network level, so the egress proxy is required
        # here. Where no proxy is set (Render), this connects directly.
        # The TLS context is the default one, so it honours
        # SSL_CERT_FILE (the VM egress CA bundle) instead of httpx's
        # bundled certifi store, which does not contain the egress CA.
        proxy = os.environ.get("HTTPS_PROXY") or os.environ.get("HTTP_PROXY")
        client = self._client or httpx.AsyncClient(
            timeout=self._timeout_s,
            trust_env=False,
            proxy=proxy or None,
            verify=ssl.create_default_context(),
        )
        close = self._client is None
        try:
            last_exc: Exception | None = None
            for attempt in range(LLM_MAX_RETRIES + 1):
                try:
                    response = await client.post(
                        f"{self.base_url}/chat/completions",
                        json=payload,
                        headers=self._headers(),
                    )
                except httpx.HTTPError as exc:
                    last_exc = exc
                    if attempt < LLM_MAX_RETRIES:
                        await asyncio.sleep(2**attempt)
                        continue
                    raise LLMError(
                        f"LLM request failed: {exc}"
                    ) from exc
                if response.status_code == 401:
                    raise LLMAuthError(
                        "LLM rejected the API key (401). "
                        "Check GROQ_API_KEY."
                    )
                if response.status_code == 429:
                    raise LLMError(
                        "LLM rate limited (429). Quota is exhausted; "
                        "the caller falls back instead of retrying."
                    )
                if (
                    response.status_code in RETRY_STATUSES
                    and attempt < LLM_MAX_RETRIES
                ):
                    await asyncio.sleep(2**attempt)
                    continue
                if response.status_code >= 400:
                    raise LLMError(
                        "LLM returned "
                        f"{response.status_code}: {response.text[:200]}"
                    )
                return response.json()
            raise LLMError(f"LLM request failed: {last_exc}")
        finally:
            if close:
                await client.aclose()

    async def complete(
        self,
        messages: list[dict[str, str]],
        temperature: float = 0.0,
        max_tokens: int = 256,
    ) -> str:
        """Return the assistant message text for a chat completion.

        Temperature defaults to 0.0 so the reply is deterministic.
        Raises LLMError (or LLMAuthError on 401) on any failure; the
        caller decides the fallback.
        """
        data = await self._post(
            {
                "model": self.model,
                "messages": messages,
                "temperature": temperature,
                "max_tokens": max_tokens,
            }
        )
        choices = data.get("choices") or []
        if not choices:
            raise LLMError("LLM returned no choices.")
        message = choices[0].get("message") or {}
        content = message.get("content")
        if not isinstance(content, str) or not content.strip():
            raise LLMError("LLM returned an empty message.")
        return content


def get_llm_client(
    http_client: httpx.AsyncClient | None = None,
) -> LLMClient:
    """Build a client from settings (URL, key and model from the environment)."""
    return LLMClient(http_client=http_client)
