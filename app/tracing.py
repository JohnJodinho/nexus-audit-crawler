"""Tracing for the Nexus Audit backend (Stage 2, observability).

One trace per request, carried from the API route through every
layer and every model call, so any failure is explainable from its
trace and any success is explainable the same way. Two mechanisms,
one trace id:

- OpenTelemetry spans across layers. A span is opened for each
  layer (ask, multi-hop, enrichment, retrieval, each model call)
  under the request trace id, so a single trace shows the whole
  path.
- Langfuse is the durable store for the traces. The Langfuse
  client (v5, OTel-native) exports the spans to Langfuse Cloud,
  and model calls are also recorded as Langfuse generations with
  their model, inputs, outputs, latency, tokens and status, so a
  generation can be read back through the Langfuse MCP server.

Fail-open rules, so tracing can never break the API:
- When the Langfuse keys are not set, or TRACING_ENABLED is off,
  tracing is disabled and every call here is a no-op.
- When the Langfuse client cannot be built (bad keys, no network,
  a broken proxy list), configure_tracing logs once and disables
  tracing instead of raising.
- Recording a span or a generation never raises: any error inside
  a tracing call is swallowed and logged at most once.

Proxy note: the Langfuse client builds its own async httpx client
with trust_env on, and this VM's NO_PROXY list holds bracketed
IPv6 literals (``[::1]``) that httpx cannot parse, so construction
fails. configure_tracing strips bracketed entries from NO_PROXY
first, the same class of workaround the LLM and embedding clients
use (they pass trust_env=False). On Render there is no NO_PROXY
list, so the strip is a no-op there.

Secrets: the Langfuse secret key is never printed or logged. It
is passed to the Langfuse client only, and the client is the only
holder of it.
"""

from __future__ import annotations

import contextlib
import contextvars
import logging
import os
import random
import re
import ssl
import sys
import uuid
from typing import Any

from app.config import settings

log = logging.getLogger("audit_crawler.tracing")

# One trace id per request, carried in a context var so every layer
# and every model call in the same request shares it. The id is a
# 32-char hex string, the OpenTelemetry trace id shape, so OTel
# spans and Langfuse observations join the same trace.
_trace_id_var: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "nexus_trace_id", default=None
)

_client: Any = None
_configured: bool | None = None

# The tracer name for the layer spans opened by trace_span. The
# Langfuse span export filter must know this name, so it is one
# constant, used both where the spans are created and where the
# export filter is defined.
_TRACER_NAME = "audit_crawler"


def _default_export_span(span: Any) -> bool:
    """The Langfuse default span export filter, or a local copy.

    The SDK default exports spans from the Langfuse SDK tracer,
    spans carrying gen_ai.* attributes, and spans from known LLM
    instrumentation scopes. It is imported from the SDK when
    available; when the SDK moves it, the local copy keeps the
    same behaviour for the cases that matter here.
    """
    try:
        from langfuse._client.span_filter import is_default_export_span

        return bool(is_default_export_span(span))
    except Exception:  # noqa: BLE001 - fall back to the local copy
        scope = getattr(span, "instrumentation_scope", None)
        if scope is not None and getattr(scope, "name", None) == "langfuse-sdk":
            return True
        attributes = getattr(span, "attributes", None) or {}
        return any(str(key).startswith("gen_ai.") for key in attributes)


def _should_export_span(span: Any) -> bool:
    """Decide whether the Langfuse span processor exports a span.

    The SDK default filter drops our layer spans: they come from
    the "audit_crawler" tracer and carry no gen_ai.* attributes,
    so they are not Langfuse SDK spans, not GenAI spans, and not
    from a known LLM instrumentor. Without this callback the
    sampled layer spans are recorded by the SDK and then dropped
    in on_end, so no span ever lands in Langfuse. This callback
    exports our layer spans and defers to the SDK default for
    everything else. It never raises: a failing check drops the
    span rather than breaking the caller.
    """
    try:
        scope = getattr(span, "instrumentation_scope", None)
        if scope is not None and getattr(scope, "name", None) == _TRACER_NAME:
            return True
        return _default_export_span(span)
    except Exception:  # noqa: BLE001 - a failing filter must not break export
        return False

# Bracketed IPv6 literals in NO_PROXY break httpx URL parsing
# (``[::1]`` is read as host ``[`` with port ``:1]``). Only those
# entries are removed; the rest of the list is kept.
_BRACKETED_NO_PROXY_RE = re.compile(r"^\s*\[.*\]\s*$")


def sanitize_no_proxy() -> None:
    """Drop bracketed IPv6 entries from NO_PROXY, in place.

    httpx cannot parse them, and the Langfuse client builds its own
    httpx client with trust_env on. The plain entries (localhost,
    127.0.0.1, ::1) stay, so local bypass behaviour is unchanged.
    """
    for var in ("NO_PROXY", "no_proxy"):
        raw = os.environ.get(var, "")
        if not raw:
            continue
        kept = [
            entry
            for entry in raw.split(",")
            if not _BRACKETED_NO_PROXY_RE.match(entry)
        ]
        os.environ[var] = ",".join(kept)


def _build_langfuse_client() -> Any:
    """Build the Langfuse client, or raise when it cannot be built."""
    from langfuse import Langfuse

    import httpx

    sanitize_no_proxy()
    proxy = os.environ.get("HTTPS_PROXY") or os.environ.get("HTTP_PROXY")
    http_client = httpx.Client(
        timeout=30.0,
        trust_env=False,
        proxy=proxy or None,
        verify=ssl.create_default_context(),
    )
    return Langfuse(
        public_key=settings.LANGFUSE_PUBLIC_KEY,
        secret_key=settings.LANGFUSE_SECRET_KEY,
        host=settings.LANGFUSE_BASE_URL,
        httpx_client=http_client,
        should_export_span=_should_export_span,
    )


def configure_tracing(client: Any = None) -> bool:
    """Set up tracing once. Returns True when tracing is on.

    With no client given, a Langfuse client is built from the env
    vars. A client may be passed in (tests use a recording fake).
    Idempotent: a second call returns the current state. Never
    raises: any failure disables tracing and logs once.
    """
    global _client, _configured
    if _configured is not None:
        return _configured
    if not settings.TRACING_ENABLED:
        _configured = False
        return False
    if client is not None:
        _client = client
        _configured = True
        return True
    if not settings.LANGFUSE_PUBLIC_KEY or not settings.LANGFUSE_SECRET_KEY:
        _configured = False
        return False
    try:
        _client = _build_langfuse_client()
    except Exception as exc:  # noqa: BLE001 - tracing must never break boot
        log.warning("[TRACING] Langfuse client failed, tracing off: %s", exc)
        _client = None
        _configured = False
        return False
    _configured = True
    return True


def reset_tracing() -> None:
    """Test helper: forget the configured state and client."""
    global _client, _configured
    _client = None
    _configured = None


def tracing_enabled() -> bool:
    """True when tracing is configured and on."""
    if _configured is None:
        return configure_tracing()
    return bool(_configured)


def get_langfuse_client() -> Any | None:
    """The Langfuse client, or None when tracing is off."""
    if not tracing_enabled():
        return None
    return _client


def new_trace_id() -> str:
    """A fresh trace id (32-char hex, the OTel trace id shape)."""
    client = get_langfuse_client()
    if client is not None:
        try:
            return str(client.create_trace_id())
        except Exception:  # noqa: BLE001 - fall back to a uuid
            pass
    return uuid.uuid4().hex


def set_trace_id(trace_id: str | None) -> None:
    """Set the trace id for the current request."""
    _trace_id_var.set(trace_id)


def current_trace_id() -> str | None:
    """The trace id for the current request, or None."""
    return _trace_id_var.get()


@contextlib.contextmanager
def trace_span(name: str, attributes: dict[str, Any] | None = None):
    """An OpenTelemetry span for one layer, under the request trace.

    A no-op when tracing is off. The span joins the request trace
    id when one is set, so the layers of one request land in one
    trace in Langfuse. When a span is already open for this request's
    trace, the new span nests under it, so the layers form a tree;
    otherwise the span joins the trace through a synthetic parent
    carrying the request trace id. Never raises, and never swallows
    an exception from the code inside the span: the span ends and
    the exception propagates to the caller.
    """
    entered = None
    span = None
    try:
        if tracing_enabled():
            from opentelemetry import trace as otel_trace
            from opentelemetry.trace import (
                NonRecordingSpan,
                SpanContext,
                TraceFlags,
            )

            tracer = otel_trace.get_tracer(_TRACER_NAME)
            trace_id = current_trace_id()
            context = None
            if trace_id:
                wanted = None
                try:
                    wanted = int(trace_id, 16)
                except (ValueError, TypeError):
                    wanted = None
                if wanted:
                    current = otel_trace.get_current_span()
                    current_context = (
                        current.get_span_context() if current is not None else None
                    )
                    if (
                        current_context is not None
                        and current_context.is_valid
                        and current_context.trace_id == wanted
                    ):
                        # Already inside a span of this request's
                        # trace: nest under it. The current context
                        # is used, so context stays None here.
                        context = None
                    else:
                        # The parent is a non-recording span carrying
                        # the request trace id, so this span joins
                        # that trace. The span id must be non-zero,
                        # so one is drawn at random; it only
                        # identifies the synthetic parent. The parent
                        # is marked sampled, so the default
                        # ParentBased sampler keeps the span: with
                        # unsampled flags the sampler drops it, and
                        # no layer span ever reaches Langfuse. This
                        # is the same marking the Langfuse SDK uses
                        # for its own remote parent.
                        parent_span_id = random.getrandbits(64) or 1
                        span_context = SpanContext(
                            trace_id=wanted,
                            span_id=parent_span_id,
                            trace_flags=TraceFlags(0x01),
                            is_remote=True,
                        )
                        context = otel_trace.set_span_in_context(
                            NonRecordingSpan(span_context)
                        )
            cm = tracer.start_as_current_span(
                name, context=context, attributes=attributes or {}
            )
            span = cm.__enter__()
            entered = cm
    except Exception:  # noqa: BLE001 - tracing must never break the caller
        entered = None
        span = None
    try:
        yield span
    finally:
        # End the span, recording the exception when one is in
        # flight, and let the caller's exception propagate. The
        # yield sits outside the setup try on purpose: an exception
        # thrown into this generator must reach the caller, not be
        # caught by the setup handler and yielded past.
        if entered is not None:
            try:
                entered.__exit__(*sys.exc_info())
            except Exception:  # noqa: BLE001 - ending a span must not break the caller
                pass


def record_generation(
    name: str,
    model: str | None = None,
    input: Any = None,
    output: Any = None,
    usage: dict[str, Any] | None = None,
    latency_s: float | None = None,
    status: str = "ok",
    reason: str | None = None,
    metadata: dict[str, Any] | None = None,
) -> None:
    """Record one model call as a Langfuse generation.

    A no-op when tracing is off. The generation carries the model,
    the inputs and outputs, the token usage, the latency, the status
    (ok or error) and the reason code when it failed, under the
    current request trace id. Never raises.
    """
    try:
        client = get_langfuse_client()
        if client is None:
            return
        trace_id = current_trace_id() or new_trace_id()
        usage_details = None
        if usage:
            usage_details = {
                key: int(value)
                for key, value in usage.items()
                if isinstance(value, (int, float)) and value is not None
            } or None
        meta = dict(metadata or {})
        if latency_s is not None:
            meta["latency_s"] = round(float(latency_s), 3)
        meta["status"] = status
        if reason:
            meta["reason_code"] = reason
        observation = client.start_observation(
            trace_context={"trace_id": trace_id},
            name=name,
            as_type="generation",
            input=input,
            output=output,
            model=model,
            usage_details=usage_details,
            metadata=meta or None,
            level="ERROR" if status != "ok" else "DEFAULT",
            status_message=reason if status != "ok" else None,
        )
        # The Langfuse v5 SDK returns an observation that must be ended
        # with .end() before its span is exported. Without the end call
        # the span stays open and no generation ever lands in Langfuse.
        if observation is not None:
            try:
                observation.end()
            except Exception:  # noqa: BLE001 - a failing end must not break the caller
                pass
    except Exception:  # noqa: BLE001 - tracing must never break the caller
        log.debug("[TRACING] record_generation failed, dropped.", exc_info=True)


def flush_tracing() -> None:
    """Flush buffered spans to Langfuse. Never raises."""
    try:
        client = get_langfuse_client()
        if client is not None:
            client.flush()
    except Exception:  # noqa: BLE001 - a flush failure must not break shutdown
        log.debug("[TRACING] flush failed.", exc_info=True)


class TraceIdMiddleware:
    """One trace id per request, on the response and in context.

    A pure ASGI middleware, so it runs before every route: it makes
    a fresh trace id, sets it as the current trace id for the
    request, and adds it as the ``X-Trace-Id`` response header, so
    every API response carries its trace id. It never raises and
    never changes the request or the response body.
    """

    def __init__(self, app: Any) -> None:
        self.app = app

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return
        trace_id = new_trace_id()
        set_trace_id(trace_id)
        try:
            from starlette.datastructures import MutableHeaders

            async def send_with_trace_id(message: Any) -> None:
                if message.get("type") == "http.response.start":
                    headers = MutableHeaders(scope=message)
                    headers["X-Trace-Id"] = trace_id
                await send(message)

            await self.app(scope, receive, send_with_trace_id)
        finally:
            set_trace_id(None)
