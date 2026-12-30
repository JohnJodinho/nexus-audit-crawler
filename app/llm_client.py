"""Client for the LLM (Groq chat completions).

This is the backend's LLM client. It was added to replace the regex
question splitting in multi-hop reasoning, which John rejected: a
regex split is a prototype that works as a demo and fails in the
real world. The LLM does the splitting; it never writes the answer.
The answer still comes only from the retrieved chunks.

The provider is Groq (OpenAI-compatible chat completions). John
directed this on 29 Dec 2026: revert from OpenRouter to Groq.
Base URL https://api.groq.com/openai/v1. Primary model
openai/gpt-oss-20b, fallback model qwen/qwen3.8-27b. Both are on the
Groq free tier: RPM 10, RPD 100, TPM 8K, TPD 200K per model, so the
two together give 200 LLM calls a day. Never use a paid model.

Contract (Groq OpenAI-compatible chat completions):
- POST {GROQ_API_URL}/chat/completions, Bearer key auth.
- Body: {"model", "messages", "temperature", "max_tokens"}.
- Reply: {"choices": [{"message": {"role": "assistant",
  "content": "..."}}], "usage": {"prompt_tokens", "completion_tokens",
  "total_tokens"}}.

The model and key come from configuration (env vars) only, never
hard-coded, never printed or logged. When the key is not set the
client is unconfigured and callers fall back to single-hop: the
whole question is one sub-question, the Phase 3 behaviour.

Rate limits (Groq, organisation level). Every response carries
x-ratelimit-remaining-requests, x-ratelimit-remaining-tokens and
reset times, and a 429 carries a retry-after header in seconds.
The client reads those headers on every call and logs them, so a
429 is never a surprise. Failure handling, every case falls back
to single-hop in the caller (the ask never fails because the LLM
failed):
- Key not set: no request is made; the client is unconfigured.
- 401 (invalid key): loud failure, no retry.
- 404 (model not found): the fallback model is tried once; if
  that also fails, the caller falls back to single-hop.
- 429 (rate limit): the client waits the retry-after value once
  (capped at 10 seconds) and then tries the fallback model. When
  both models return 429, it raises LLMRateLimitError carrying the
  retry-after, and the caller falls back to single-hop with
  llm_status rate_limited. Never a silent fallback.
- 503/504 (service unavailable or timeout at the provider): retry
  with backoff, at most 2 retries.
- Timeout on the request: retry once.
- Empty choices, an empty message, a reply that is not a usable
  list, invalid JSON, or an empty list: the caller falls back to
  single-hop (the parsing lives in app.multi_hop).

The client records the outcome of its calls in last_llm_status,
so the caller can say why the LLM path behaved as it did. When
both models return 429 in one call, the status is rate_limited
with the retry-after. A later successful call does not clear a
rate_limited status from an earlier call on the same client, so
the caller still sees that the request was degraded. Within one
call, a primary 429 followed by a fallback success is ok, with
the fallback model recorded, because the call succeeded.
"""

from __future__ import annotations

import asyncio
import logging
import os
import ssl
import time
from typing import Any

import httpx

from app.config import settings

log = logging.getLogger("audit_crawler.llm")

LLM_TIMEOUT_S = 30.0
LLM_MAX_RETRIES = 2
LLM_TIMEOUT_RETRIES = 1
RETRY_STATUSES = (503, 504)

# The wait after a 429 is capped, so a daily-limit retry-after
# (which can be hours) never stalls a request. The fallback model
# has its own separate daily budget, so it is tried after a short
# wait instead.
RATE_LIMIT_WAIT_CAP_S = 10.0
RATE_LIMIT_DEFAULT_WAIT_S = 2.0


class LLMError(RuntimeError):
    """The LLM returned an error or a bad payload."""


class LLMAuthError(LLMError):
    """The LLM rejected the key (401). Fix the key."""


class LLMModelNotFoundError(LLMError):
    """The LLM model was not found (404). Try the fallback model."""


class LLMRateLimitError(LLMError):
    """The LLM rate limited the request (429).

    Carries retry_after in seconds when the provider sent one, so
    the caller can say how long to wait. Raised only when both
    models returned 429; a single-model 429 is handled inside
    complete by waiting once and trying the fallback.
    """

    def __init__(self, message: str, retry_after: float | None = None) -> None:
        super().__init__(message)
        self.retry_after = retry_after


def llm_configured() -> bool:
    """True when a Groq API key is set."""
    return bool(settings.GROQ_API_KEY)


def _parse_retry_after(headers: Any) -> float | None:
    """Retry-after in seconds from response headers, or None."""
    raw = None
    try:
        raw = headers.get("retry-after")
    except Exception:  # noqa: BLE001 - a header read must not fail the call
        raw = None
    if raw is None:
        return None
    try:
        return float(raw)
    except (TypeError, ValueError):
        return None


def _rate_limit_headers(headers: Any) -> dict[str, Any]:
    """The Groq rate-limit headers that matter, as plain values."""
    out: dict[str, Any] = {}
    for name in (
        "x-ratelimit-remaining-requests",
        "x-ratelimit-remaining-tokens",
        "x-ratelimit-reset-requests",
        "x-ratelimit-reset-tokens",
    ):
        try:
            value = headers.get(name)
        except Exception:  # noqa: BLE001 - a header read must not fail the call
            value = None
        if value is not None:
            out[name] = value
    return out


class LLMClient:
    """Async client for Groq chat completions."""

    def __init__(
        self,
        base_url: str | None = None,
        api_key: str | None = None,
        model: str | None = None,
        fallback_model: str | None = None,
        http_client: httpx.AsyncClient | None = None,
        timeout_s: float = LLM_TIMEOUT_S,
    ) -> None:
        self.base_url = (base_url or settings.GROQ_API_URL).rstrip("/")
        self.api_key = api_key if api_key is not None else settings.GROQ_API_KEY
        self.model = model or settings.GROQ_MODEL
        self.fallback_model = (
            fallback_model
            if fallback_model is not None
            else settings.GROQ_FALLBACK_MODEL
        )
        self._client = http_client
        self._timeout_s = timeout_s
        # Outcome of the calls made through this client, for the
        # caller to report. Starts ok; a rate limit sticks.
        self.last_llm_status: dict[str, Any] = {"status": "ok"}
        self._rate_limited = False

    @property
    def configured(self) -> bool:
        """True when a key is set, so a call can be attempted."""
        return bool(self.api_key)

    def _headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self.api_key}"}

    def _mark_rate_limited(self, retry_after: float | None) -> None:
        """Record a rate limit. It sticks for the life of the client."""
        self._rate_limited = True
        self.last_llm_status = {
            "status": "rate_limited",
            "retry_after": retry_after,
        }

    def _mark_ok(
        self, model: str, usage: dict[str, Any] | None, latency_s: float
    ) -> None:
        """Record a successful call, unless a rate limit already stuck."""
        if self._rate_limited:
            return
        status: dict[str, Any] = {
            "status": "ok",
            "model": model,
            "latency_s": round(latency_s, 3),
        }
        if usage:
            status["tokens"] = {
                "prompt": usage.get("prompt_tokens"),
                "completion": usage.get("completion_tokens"),
                "total": usage.get("total_tokens"),
            }
        self.last_llm_status = status

    def _mark_error(self, reason: str) -> None:
        """Record a failed call, unless a rate limit already stuck."""
        if self._rate_limited:
            return
        self.last_llm_status = {"status": "error", "reason": reason}

    async def _post(
        self, payload: dict[str, Any], max_retries: int
    ) -> dict[str, Any]:
        """Send one chat completions request, with retries.

        max_retries bounds the retries for 503, 504 and transport
        errors. A timeout is retried at most once
        (LLM_TIMEOUT_RETRIES), however many retries are left. 401
        raises LLMAuthError and 404 raises LLMModelNotFoundError,
        neither retries. A 429 raises LLMRateLimitError at once, with
        the retry-after from the headers; the caller decides the
        fallback, it is not retried here. Any other 4xx or 5xx raises
        LLMError. Every response is logged with its model, status,
        latency, token usage and rate-limit headers.
        """
        if not self.configured:
            self.last_llm_status = {"status": "unconfigured"}
            raise LLMError("LLM is not configured: set GROQ_API_KEY.")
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
                started = time.monotonic()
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
                latency_s = time.monotonic() - started
                model = str(payload.get("model") or "")
                rate_headers = _rate_limit_headers(response.headers)
                if response.status_code == 401:
                    log.warning(
                        "[LLM] model=%s status=401 latency=%.3fs "
                        "rate_limit=%s",
                        model,
                        latency_s,
                        rate_headers,
                    )
                    raise LLMAuthError(
                        "LLM rejected the API key (401). "
                        "Check GROQ_API_KEY."
                    )
                if response.status_code == 404:
                    log.warning(
                        "[LLM] model=%s status=404 latency=%.3fs "
                        "rate_limit=%s",
                        model,
                        latency_s,
                        rate_headers,
                    )
                    raise LLMModelNotFoundError(
                        "LLM model not found (404): "
                        f"{model}."
                    )
                if response.status_code == 429:
                    retry_after = _parse_retry_after(response.headers)
                    log.warning(
                        "[LLM] model=%s status=429 latency=%.3fs "
                        "retry_after=%s rate_limit=%s",
                        model,
                        latency_s,
                        retry_after,
                        rate_headers,
                    )
                    raise LLMRateLimitError(
                        "LLM rate limited the request (429).",
                        retry_after=retry_after,
                    )
                if (
                    response.status_code in RETRY_STATUSES
                    and attempt < max_retries
                ):
                    await asyncio.sleep(2**attempt)
                    continue
                if response.status_code in RETRY_STATUSES:
                    log.warning(
                        "[LLM] model=%s status=%s after retries "
                        "latency=%.3fs rate_limit=%s",
                        model,
                        response.status_code,
                        latency_s,
                        rate_headers,
                    )
                    raise LLMError(
                        "LLM returned "
                        f"{response.status_code} after retries."
                    )
                if response.status_code >= 400:
                    log.warning(
                        "[LLM] model=%s status=%s latency=%.3fs "
                        "rate_limit=%s",
                        model,
                        response.status_code,
                        latency_s,
                        rate_headers,
                    )
                    raise LLMError(
                        "LLM returned "
                        f"{response.status_code}: {response.text[:200]}"
                    )
                data = response.json()
                usage = data.get("usage") if isinstance(data, dict) else None
                log.info(
                    "[LLM] model=%s status=200 latency=%.3fs "
                    "tokens=%s rate_limit=%s",
                    model,
                    latency_s,
                    usage,
                    rate_headers,
                )
                self._mark_ok(
                    model,
                    usage if isinstance(usage, dict) else None,
                    latency_s,
                )
                return data
            raise LLMError(f"LLM request failed: {last_exc}")
        finally:
            if close:
                await client.aclose()

    async def complete(
        self,
        messages: list[dict[str, str]],
        temperature: float = 0.0,
        max_tokens: int = 256,
        purpose: str = "llm",
    ) -> str:
        """Return the assistant message text for a chat completion.

        Tries the primary model first. On a 404 (model not found)
        it tries the fallback model once. On a 429 (rate limit) it
        waits the retry-after value once (capped at 10 seconds) and
        then tries the fallback model. When the fallback also returns
        429, it raises LLMRateLimitError carrying the retry-after, so
        the caller can say so explicitly. Any other failure raises
        LLMError (or LLMAuthError on 401); the caller decides the
        fallback (single-hop). Temperature defaults to 0.0 so the
        reply is deterministic.

        Every call is recorded as a Langfuse generation (Stage 2):
        the model, the input messages, the output, the token usage,
        the latency and the status, under the request trace id. The
        recording never raises and never changes the result. The
        purpose names the call (``decompose`` for question
        splitting, ``rewrite`` for the enrichment rewrite), so the
        generation in Langfuse says what the call was for.
        """
        from app import reason_codes
        from app.tracing import record_generation

        started = time.monotonic()
        attempted_model = self.model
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
                record_generation(
                    name=f"llm.{purpose}",
                    model=attempted_model,
                    input=messages,
                    output=None,
                    usage=None,
                    latency_s=time.monotonic() - started,
                    status="error",
                    reason=reason_codes.LLM_MODEL_NOT_FOUND,
                )
                raise LLMError(
                    f"LLM model not found (404): {self.model}."
                ) from None
            log.warning(
                "[LLM] Primary model %s not found (404), "
                "trying fallback %s.",
                self.model,
                self.fallback_model,
            )
            attempted_model = self.fallback_model
            payload = {**payload, "model": self.fallback_model}
            try:
                data = await self._post(payload, 0)
            except LLMModelNotFoundError:
                record_generation(
                    name=f"llm.{purpose}",
                    model=attempted_model,
                    input=messages,
                    output=None,
                    usage=None,
                    latency_s=time.monotonic() - started,
                    status="error",
                    reason=reason_codes.LLM_MODEL_NOT_FOUND,
                )
                raise LLMError(
                    "LLM models not found: "
                    f"{self.model} and {self.fallback_model} "
                    "both returned 404."
                ) from None
        except LLMRateLimitError as exc:
            if self.fallback_model == self.model:
                self._mark_rate_limited(exc.retry_after)
                record_generation(
                    name=f"llm.{purpose}",
                    model=attempted_model,
                    input=messages,
                    output=None,
                    usage=None,
                    latency_s=time.monotonic() - started,
                    status="error",
                    reason=reason_codes.RATE_LIMITED,
                    metadata={"retry_after": exc.retry_after},
                )
                raise
            wait = exc.retry_after
            if wait is None:
                wait = RATE_LIMIT_DEFAULT_WAIT_S
            wait = min(wait, RATE_LIMIT_WAIT_CAP_S)
            log.warning(
                "[LLM] Primary model %s rate limited (429), "
                "waiting %.1fs then trying fallback %s.",
                self.model,
                wait,
                self.fallback_model,
            )
            await asyncio.sleep(wait)
            attempted_model = self.fallback_model
            payload = {**payload, "model": self.fallback_model}
            try:
                data = await self._post(payload, 0)
            except LLMRateLimitError as fallback_exc:
                self._mark_rate_limited(fallback_exc.retry_after)
                record_generation(
                    name=f"llm.{purpose}",
                    model=attempted_model,
                    input=messages,
                    output=None,
                    usage=None,
                    latency_s=time.monotonic() - started,
                    status="error",
                    reason=reason_codes.RATE_LIMITED,
                    metadata={"retry_after": fallback_exc.retry_after},
                )
                raise LLMRateLimitError(
                    "LLM rate limited the request (429) on both "
                    f"{self.model} and {self.fallback_model}.",
                    retry_after=fallback_exc.retry_after,
                ) from None
        except LLMError as exc:
            # Auth errors, transport failures, timeouts and 5xx
            # after retries all land here. The reason code names
            # the failure; the caller decides the fallback.
            if isinstance(exc, LLMAuthError):
                code = reason_codes.LLM_AUTH_ERROR
            else:
                code = reason_codes.LLM_ERROR
            record_generation(
                name=f"llm.{purpose}",
                model=attempted_model,
                input=messages,
                output=None,
                usage=None,
                latency_s=time.monotonic() - started,
                status="error",
                reason=code,
            )
            raise
        choices = data.get("choices") or []
        if not choices:
            self._mark_error("LLM returned no choices.")
            record_generation(
                name=f"llm.{purpose}",
                model=attempted_model,
                input=messages,
                output=None,
                usage=None,
                latency_s=time.monotonic() - started,
                status="error",
                reason=reason_codes.LLM_ERROR,
            )
            raise LLMError("LLM returned no choices.")
        message = choices[0].get("message") or {}
        content = message.get("content")
        if not isinstance(content, str) or not content.strip():
            self._mark_error("LLM returned an empty message.")
            record_generation(
                name=f"llm.{purpose}",
                model=attempted_model,
                input=messages,
                output=None,
                usage=None,
                latency_s=time.monotonic() - started,
                status="error",
                reason=reason_codes.LLM_ERROR,
            )
            raise LLMError("LLM returned an empty message.")
        status = self.last_llm_status
        tokens = status.get("tokens") if isinstance(status, dict) else None
        usage = None
        if isinstance(tokens, dict):
            usage = {
                "input": tokens.get("prompt"),
                "output": tokens.get("completion"),
                "total": tokens.get("total"),
            }
        record_generation(
            name=f"llm.{purpose}",
            model=(
                status.get("model")
                if isinstance(status, dict) and status.get("model")
                else attempted_model
            ),
            input=messages,
            output=content,
            usage=usage,
            latency_s=time.monotonic() - started,
            status="ok",
        )
        return content


def get_llm_client(
    http_client: httpx.AsyncClient | None = None,
) -> LLMClient:
    """Build a client from settings (URL, key and model from the environment)."""
    return LLMClient(http_client=http_client)
