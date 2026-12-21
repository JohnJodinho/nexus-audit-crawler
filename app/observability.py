"""Phase 3 Part B observability: structured stdout + best-effort durable log.

One new durable store, ``system_logs``, for operational events that are
not crawl-scoped and not API mutations: health-check history, SSE
disconnects, worker/Appwrite failures, dispatch outcomes, login timings,
consolidation runs, janitor reclaims. See
``PHASE3_FAILURE_MODES.md`` Part B (``~/workspace/proactivity/nexus-audit-recon/``).

Load-bearing rules (all of §B.3):

1. **Never block the request path.** Callers use :func:`emit_event`
   (fire-and-forget ``asyncio.create_task``); :func:`record_event` itself
   swallows every failure, logs to stdout at most once, and drops the row.
   A dead Supabase must not take down the API.
2. **Never log a secret.** Every string is redacted before insert: URLs
   carrying credentials are reduced to scheme/host/port, bearer tokens are
   replaced, and any ``details`` key whose name matches
   ``token|secret|password|api_key|apikey|key|auth`` (case-insensitive) is
   dropped outright. No secret value may ever reach ``system_logs``,
   stdout, PR text or chat.
3. **Bounded volume.** Health is recorded on state change / failure plus
   a 60 s heartbeat — never per probe. Rate-limit 429s are recorded once
   per burst (first per IP-hash per minute). SSE disconnects are one row
   per stream.
4. **Testable without live services.** The session factory is injectable
   (same pattern as ``health_checks.check_dependencies``).
"""

from __future__ import annotations

import asyncio
import datetime
import json
import logging
import re
import time
from typing import Any

from app.db.engine import get_sessionmaker
from app.models.schema import SystemLog
from app.redis_client import redacted_redis_url

log = logging.getLogger("audit_crawler.observability")

# ---------------------------------------------------------------------------
# Redaction
# ---------------------------------------------------------------------------

_SENSITIVE_KEY = re.compile(r"token|secret|password|api_key|apikey|key|auth", re.IGNORECASE)
_BEARER_RE = re.compile(r"(Bearer\s+)[^\s\"'}]+", re.IGNORECASE)
# scheme://[user[:password]@]host... — any URL carrying credentials.
_URL_WITH_CREDS_RE = re.compile(
    r"([A-Za-z][A-Za-z0-9+.\-]*://)(?:[^\s/@\"':]+(?::[^\s/@\"']*)?@)([^\s/\"'}]+)"
)


def redact_text(value: str) -> str:
    """Remove credentials and bearer tokens from a free-text string."""
    redacted = _BEARER_RE.sub(r"\1[REDACTED]", value)

    def _replace_url(match: re.Match[str]) -> str:
        scheme, hostport = match.group(1), match.group(2)
        try:
            return redacted_redis_url(f"{scheme}user@{hostport}")
        except Exception:
            return f"{scheme}{hostport.split(':')[0]}"

    return _URL_WITH_CREDS_RE.sub(_replace_url, redacted)


def sanitize_details(details: dict[str, Any] | None) -> dict[str, Any]:
    """Return a JSON-safe copy of ``details`` with secrets removed.

    Keys matching :data:`_SENSITIVE_KEY` are dropped; string values are
    passed through :func:`redact_text` (Redis URLs, bearer tokens);
    anything not JSON-serialisable is stringified and then redacted.
    """
    if not details:
        return {}
    cleaned: dict[str, Any] = {}
    for key, value in details.items():
        if _SENSITIVE_KEY.search(str(key)):
            continue
        cleaned[str(key)] = _sanitize_value(value)
    return cleaned


def _sanitize_value(value: Any) -> Any:
    if isinstance(value, str):
        return redact_text(value)
    if isinstance(value, dict):
        return {
            str(k): _sanitize_value(v)
            for k, v in value.items()
            if not _SENSITIVE_KEY.search(str(k))
        }
    if isinstance(value, (list, tuple)):
        return [_sanitize_value(item) for item in value]
    if isinstance(value, (int, float, bool)) or value is None:
        return value
    try:
        json.dumps(value)
    except (TypeError, ValueError):
        return redact_text(str(value))
    return value


# ---------------------------------------------------------------------------
# Structured stdout
# ---------------------------------------------------------------------------


class JsonFormatter(logging.Formatter):
    """One JSON object per log line (``ts``, ``level``, ``component``, ...).

    Attached to the dedicated ``audit_crawler.observability`` logger so
    Render logs become greppable without a new pipeline. Existing
    human-readable file handlers are untouched.
    """

    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "ts": datetime.datetime.fromtimestamp(
                record.created, datetime.timezone.utc
            ).isoformat(),
            "level": record.levelname,
            "component": getattr(record, "component", "observability"),
            "event_type": getattr(record, "event_type", record.name),
            "crawl_id": getattr(record, "crawl_id", None),
            "request_id": getattr(record, "request_id", None),
            "message": record.getMessage(),
            "details": getattr(record, "details", {}),
        }
        return json.dumps(payload, default=str, ensure_ascii=False)


def get_observability_logger() -> logging.Logger:
    """Dedicated JSON logger; idempotent."""
    logger = logging.getLogger("audit_crawler.observability")
    if not any(isinstance(h, logging.StreamHandler) and isinstance(h.formatter, JsonFormatter) for h in logger.handlers):
        handler = logging.StreamHandler()
        handler.setFormatter(JsonFormatter())
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
        logger.propagate = False
    return logger


def _emit_stdout(
    level: str,
    component: str,
    event_type: str,
    message: str,
    details: dict[str, Any],
    crawl_id: Any = None,
    request_id: str | None = None,
) -> None:
    logger = get_observability_logger()
    numeric = getattr(logging, level.upper(), logging.INFO)
    logger.log(
        numeric,
        message,
        extra={
            "component": component,
            "event_type": event_type,
            "crawl_id": str(crawl_id) if crawl_id is not None else None,
            "request_id": request_id,
            "details": details,
        },
    )


# ---------------------------------------------------------------------------
# Durable writer
# ---------------------------------------------------------------------------


async def record_event(
    level: str,
    component: str,
    event_type: str,
    message: str,
    details: dict[str, Any] | None = None,
    crawl_id: Any = None,
    request_id: str | None = None,
    session_factory=None,
) -> bool:
    """Insert one ``system_logs`` row. Never raises; fails open.

    Returns True when the row was written, False when it was dropped
    (the failure itself is visible in stdout via the JSON logger).
    """
    clean_details = sanitize_details(details)
    clean_message = redact_text(message)
    _emit_stdout(level, component, event_type, clean_message, clean_details, crawl_id, request_id)
    try:
        factory = session_factory or get_sessionmaker()
        async with factory() as session:
            session.add(
                SystemLog(
                    level=level.upper(),
                    component=component,
                    event_type=event_type,
                    crawl_id=crawl_id,
                    request_id=request_id,
                    message=clean_message,
                    details=clean_details,
                )
            )
            await session.commit()
    except Exception as exc:  # noqa: BLE001 - the writer must never raise
        _emit_stdout(
            "ERROR",
            "observability",
            "record_event_failed",
            f"system_logs write failed ({type(exc).__name__}); event dropped.",
            {"event_type": event_type, "component": component},
            crawl_id,
            request_id,
        )
        return False
    return True


def emit_event(
    level: str,
    component: str,
    event_type: str,
    message: str,
    details: dict[str, Any] | None = None,
    crawl_id: Any = None,
    request_id: str | None = None,
    session_factory=None,
) -> asyncio.Task | None:
    """Fire-and-forget :func:`record_event`: never blocks the caller.

    Returns the background task (or None when no event loop is running,
    in which case only the stdout line is emitted). Callers must not
    await the return value on the request path.
    """
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        _emit_stdout(
            level, component, event_type, redact_text(message),
            sanitize_details(details), crawl_id, request_id,
        )
        return None
    task = loop.create_task(
        record_event(
            level, component, event_type, message,
            details=details, crawl_id=crawl_id,
            request_id=request_id, session_factory=session_factory,
        )
    )

    def _swallow(_task: asyncio.Task) -> None:
        try:
            _task.result()
        except Exception:  # noqa: BLE001 - record_event already logged it
            pass

    task.add_done_callback(_swallow)
    return task


# ---------------------------------------------------------------------------
# Bounded volume: burst dedup (rate-limit 429s) and health recording
# ---------------------------------------------------------------------------

_burst_last_seen: dict[str, float] = {}


def burst_allowed(key: str, window_seconds: float = 60.0) -> bool:
    """True once per ``window_seconds`` for ``key`` (first 429 per burst)."""
    now = time.monotonic()
    last = _burst_last_seen.get(key)
    if last is not None and now - last < window_seconds:
        return False
    _burst_last_seen[key] = now
    return True


_HEALTH_HEARTBEAT_SECONDS = 60.0
_last_health_signature: tuple | None = None
_last_health_recorded_at: float | None = None


def reset_health_recording() -> None:
    """Test helper: forget the last recorded health state."""
    global _last_health_signature, _last_health_recorded_at
    _last_health_signature = None
    _last_health_recorded_at = None


async def maybe_record_health(
    results: dict[str, dict[str, str]],
    session_factory=None,
) -> bool:
    """Record a ``health_check`` row on state change / failure / heartbeat.

    Health is NOT recorded on every probe (Render probes ~every 5 s):
    a row is written when any dependency status changed since the last
    recorded probe, when any dependency reports ``error``, or when 60 s
    have passed since the last recorded row (heartbeat). Returns True
    when a row was written.

    Note the boot-failure caveat (FM-A3): a failing startup gate kills
    the process before it can write, so the durable signal of a
    boot-loop is the *absence* of new heartbeats after the last healthy
    probe.
    """
    global _last_health_signature, _last_health_recorded_at
    signature = tuple(sorted((name, entry.get("status")) for name, entry in results.items()))
    any_error = any(entry.get("status") != "ok" for entry in results.values())
    now = time.monotonic()
    heartbeat_due = (
        _last_health_recorded_at is None
        or now - _last_health_recorded_at >= _HEALTH_HEARTBEAT_SECONDS
    )
    if signature == _last_health_signature and not any_error and not heartbeat_due:
        return False
    _last_health_signature = signature
    _last_health_recorded_at = now
    level = "ERROR" if any_error else "INFO"
    message = (
        "Health check: dependency failure."
        if any_error
        else "Health check: all dependencies ok."
    )
    details = {name: entry.get("status") for name, entry in results.items()}
    return await record_event(
        level, "health", "health_check", message,
        details=details, session_factory=session_factory,
    )


def schedule_health_recording(results: dict[str, dict[str, str]]) -> None:
    """Fire-and-forget wrapper for :func:`maybe_record_health` (probe path)."""
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return
    task = loop.create_task(maybe_record_health(results))
    task.add_done_callback(lambda _t: _t.exception() if not _t.cancelled() else None)
