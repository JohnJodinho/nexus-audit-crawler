"""Client for the LLM (OpenRouter chat completions, free tier).

This is the backend's LLM client. It was added to replace the regex
question splitting in multi-hop reasoning, which John rejected: a
regex split is a prototype that works as a demo and fails in the
real world. The LLM does the splitting; it never writes the answer.
The answer still comes only from the retrieved chunks.

The provider is OpenRouter (OpenAI-compatible chat completions).
John directed this on 29 Dec 2026: no Groq, OpenRouter free tier
models only. Base URL https://openrouter.ai/api/v1. Primary model
z-ai/glm-5.3:free, fallback model google/gemma-4-31b-it:free. Both
are free (prompt and completion price 0). Never use a paid model.

Contract (OpenRouter OpenAI-compatible chat completions):
- POST {OPENROUTER_API_URL}/chat/completions, Bearer key auth.
- Body: {"model", "messages", "temperature", "max_tokens"}.
- Reply: {"choices": [{"message": {"role": "assistant",
  "content": "..."}}]}.

The model and key come from configuration (env vars) only, never
hard-coded, never printed or logged. When the key is not set the
client is unconfigured and callers fall back to single-hop: the
whole question is one sub-question, the Phase 3 behaviour.

Failure handling, every case falls back to single-hop in the
caller (the ask never fails because the LLM failed):
- Key not set: no request is made; the client is unconfigured.
- 401 (invalid key): loud failure, no retry.
- 402 (insufficient credits or payment required): no retry.
- 404 (model not found): the fallback model is tried once; if
  that also fails, the caller falls back to single-hop.
- 429 (rate limit): retry with backoff, at most 2 retries.
- 503/504 (service unavailable or timeout at the provider): retry
  with backoff, at most 2 retries.
- Timeout on the request: retry once.
- Empty choices, an empty message, a reply that is not a usable
  list, invalid JSON, or an empty list: the caller falls back to
  single-hop (the parsing lives in app.multi_hop).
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

LLM_TIMEOUT_S = 30.0
LLM_MAX_RETRIES = 2
LLM_TIMEOUT_RETRIES = 1
RETRY_STATUSES = (429, 503, 504)


class LLMError(RuntimeError):
    """The LLM returned an error or a bad payload."""


class LLMAuthError(LLMError):
    """The LLM rejected the key (401). Fix the key."""


class LLMPaymentError(LLMError):
    """The LLM refused the request (402): insufficient credits."""


class LLMModelNotFoundError(LLMError):
    """The LLM model was not found (404). Try the fallback model."""


def llm_configured() -> bool:
    """True when an OpenRouter API key is set."""
    return bool(settings.OPENROUTER_API_KEY)


class LLMClient:
    """Async client for OpenRouter chat completions."""

    def __init__(
        self,
        base_url: str | None = None,
        api_key: str | None = None,
        model: str | None = None,
        fallback_model: str | None = None,
        http_client: httpx.AsyncClient | None = None,
        timeout_s: float = LLM_TIMEOUT_S,
    ) -> None:
        self.base_url = (base_url or settings.OPENROUTER_API_URL).rstrip("/")
        self.api_key = api_key if api_key is not None else settings.OPENROUTER_API_KEY
        self.model = model or settings.OPENROUTER_MODEL
        self.fallback_model = (
            fallback_model
            if fallback_model is not None
            else settings.OPENROUTER_FALLBACK_MODEL
        )
        self._client = http_client
        self._timeout_s = timeout_s

    @property
    def configured(self) -> bool:
        """True when a key is set, so a call can be attempted."""
        return bool(self.api_key)

    def _headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self.api_key}"}

    async def _post(
        self, payload: dict[str, Any], max_retries: int
    ) -> dict[str, Any]:
        """Send one chat completions request, with retries.

        max_retries bounds the retries for 429, 503, 504 and
        transport errors. A timeout is retried at most once
        (LLM_TIMEOUT_RETRIES), however many retries are left. 401,
        402 and 404 never retry: 401 raises LLMAuthError, 402 raises
        LLMPaymentError, 404 raises LLMModelNotFoundError. Any other
        4xx or 5xx raises LLMError.
        """
        if not self.configured:
            raise LLMError("LLM is not configured: set OPENROUTER_API_KEY.")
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
            timeout_retries = 0
            last_exc: Exception | None = None
            for attempt in range(max_retries + 1):
                try:
                    response = await client.post(
                        f"{self.base_url}/chat/completions",
                        json=payload,
                        headers=self._headers(),
                    )
                except httpx.TimeoutException as exc:
                    last_exc = exc
                    if timeout_retries < LLM_TIMEOUT_RETRIES:
                        timeout_retries += 1
                        await asyncio.sleep(2**attempt)
                        continue
                    raise LLMError(
                        f"LLM request timed out: {exc}"
                    ) from exc
                except httpx.HTTPError as exc:
                    last_exc = exc
                    if attempt < max_retries:
                        await asyncio.sleep(2**attempt)
                        continue
                    raise LLMError(
                        f"LLM request failed: {exc}"
                    ) from exc
                if response.status_code == 401:
                    raise LLMAuthError(
                        "LLM rejected the API key (401). "
                        "Check OPENROUTER_API_KEY."
                    )
                if response.status_code == 402:
                    raise LLMPaymentError(
                        "LLM refused the request (402): insufficient "
                        "credits or payment required. Check the "
                        "OpenRouter account."
                    )
                if response.status_code == 404:
                    raise LLMModelNotFoundError(
                        "LLM model not found (404): "
                        f"{payload.get('model')}."
                    )
                if (
                    response.status_code in RETRY_STATUSES
                    and attempt < max_retries
                ):
                    await asyncio.sleep(2**attempt)
                    continue
                if response.status_code in RETRY_STATUSES:
                    raise LLMError(
                        "LLM returned "
                        f"{response.status_code} after retries."
                    )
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

        Tries the primary model first. On a 404 (model not found)
        it tries the fallback model once. Any other failure raises
        LLMError (or LLMAuthError on 401, LLMPaymentError on 402);
        the caller decides the fallback (single-hop). Temperature
        defaults to 0.0 so the reply is deterministic.
        """
        payload = {
            "model": self.model,
            "messages": messages,
            "temperature": temperature,
            "max_tokens": max_tokens,
        }
        try:
            data = await self._post(payload, LLM_MAX_RETRIES)
        except LLMModelNotFoundError:
            if self.fallback_model == self.model:
                raise LLMError(
                    f"LLM model not found (404): {self.model}."
                ) from None
            log.warning(
                "[LLM] Primary model %s not found (404), "
                "trying fallback %s.",
                self.model,
                self.fallback_model,
            )
            payload = {**payload, "model": self.fallback_model}
            try:
                data = await self._post(payload, 0)
            except LLMModelNotFoundError:
                raise LLMError(
                    "LLM models not found: "
                    f"{self.model} and {self.fallback_model} "
                    "both returned 404."
                ) from None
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
