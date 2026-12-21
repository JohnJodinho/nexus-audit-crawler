"""Console-side telemetry intake (Phase 3 Part B, W-3/B.5).

Observability-only endpoint: the console reports its own SSE disconnects
here. Authenticated, rate-limited by the global ``/api`` middleware,
allowlisted ``event_type``, one ``system_logs`` row with
``component='console'`` per accepted report. Returns 202. This is not a
product feature — no crawl data is read or written.
"""

from __future__ import annotations

import uuid
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel, Field

from app.api.auth import require_authenticated_principal
from app.observability import emit_event

router = APIRouter(prefix="/api/telemetry", tags=["Telemetry"])

ALLOWED_CLIENT_EVENT_TYPES = frozenset({"sse_disconnect", "sse_reconnect"})


class ClientEventRequest(BaseModel):
    """One console-side observability event."""

    event_type: str = Field(min_length=1, max_length=64)
    crawl_id: str | None = Field(default=None, max_length=128)
    duration_seconds: float | None = Field(default=None, ge=0)
    retry_count: int | None = Field(default=None, ge=0)
    details: dict[str, Any] = Field(default_factory=dict)


@router.post("/client-events", status_code=status.HTTP_202_ACCEPTED)
async def report_client_event(
    payload: ClientEventRequest,
    principal=Depends(require_authenticated_principal),
):
    """Accept one console telemetry event; fire-and-forget into system_logs."""
    if payload.event_type not in ALLOWED_CLIENT_EVENT_TYPES:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail={
                "code": "INVALID_CLIENT_EVENT_TYPE",
                "message": f"event_type must be one of {sorted(ALLOWED_CLIENT_EVENT_TYPES)}.",
            },
        )
    details = dict(payload.details or {})
    if payload.duration_seconds is not None:
        details["duration_seconds"] = payload.duration_seconds
    if payload.retry_count is not None:
        details["retry_count"] = payload.retry_count
    crawl_uuid = None
    if payload.crawl_id:
        try:
            crawl_uuid = uuid.UUID(payload.crawl_id)
        except ValueError:
            # Console SSE uses crawl slugs (e.g. "crawl-…"); keep the raw
            # value in details rather than rejecting the report.
            details["crawl_ref"] = payload.crawl_id
    emit_event(
        "INFO",
        "console",
        payload.event_type,
        f"Console reported {payload.event_type}.",
        details=details,
        crawl_id=crawl_uuid,
    )
    return {"status": "accepted", "event_type": payload.event_type}
