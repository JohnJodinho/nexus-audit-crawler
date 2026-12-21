"""
app/api/routes/control.py
=========================
Lifecycle state machine controllers: Cancel, Pause, Resume, Consolidate, and DLQ Replay.
"""

from __future__ import annotations

import datetime
import logging
from typing import Any, Dict

import redis.asyncio as aioredis
from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import get_db, get_redis, resolve_crawl_uuid
from app.api.event_log import append_crawl_event
from app.api.schemas import CrawlControlResponse
from app.consolidation import consolidate_crawl
from app.crawl_progress import TERMINAL_STATUSES
from app.models.schema import Crawl, DeadLetterTask
from app.redis_client import (
    dlq_key,
    tasks_key,
)
from app.utils.utilities import canonicalize_url, get_fingerprint

log = logging.getLogger("audit_crawler.api.control")

router = APIRouter()


@router.post("/{crawl_id}/cancel", response_model=CrawlControlResponse)
async def cancel_crawl(
    crawl_id: str,
    db: AsyncSession = Depends(get_db),
    redis: aioredis.Redis = Depends(get_redis),
):
    """
    Cancel an in-flight crawl job.
    Sets Redis cancellation flag and transitions database state to 'cancelled'.
    """
    crawl_uuid = resolve_crawl_uuid(crawl_id)
    stmt = select(Crawl).where(Crawl.id == crawl_uuid)
    res = await db.execute(stmt)
    crawl = res.scalar_one_or_none()

    if not crawl:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Crawl '{crawl_id}' not found.",
        )

    prev_status = crawl.status
    if prev_status in ("completed", "cancelled", "finished"):
        return CrawlControlResponse(
            crawl_id=crawl_id,
            action="cancelled",
            previous_status=prev_status,
            current_status=prev_status,
            message=f"Crawl '{crawl_id}' is already in terminal state '{prev_status}'.",
        )

    # 1. Set Redis cancel flag
    await redis.set(f"crawl:{crawl_id}:control:cancelled", "1", ex=86400)

    # 2. Release seed lock
    seed_fp = get_fingerprint(canonicalize_url(crawl.target_url))
    await redis.delete(f"lock:crawl:seed:{seed_fp}")

    # 3. Update DB status
    crawl.status = "cancelled"
    crawl.finished_at = datetime.datetime.now(datetime.UTC)
    await append_crawl_event(
        db,
        crawl_uuid,
        "crawl.status_changed",
        {"crawl_id": crawl_id, "from": prev_status, "to": "cancelled", "status": "cancelled"},
        redis=redis,
    )
    await db.commit()

    log.info("[LIFECYCLE] Cancelled crawl %s (was: %s)", crawl_id, prev_status)

    return CrawlControlResponse(
        crawl_id=crawl_id,
        action="cancelled",
        previous_status=prev_status,
        current_status="cancelled",
        message=f"Crawl '{crawl_id}' was cancelled successfully. Workers will abort remaining tasks.",
    )


@router.post("/{crawl_id}/pause", response_model=CrawlControlResponse)
async def pause_crawl(
    crawl_id: str,
    db: AsyncSession = Depends(get_db),
    redis: aioredis.Redis = Depends(get_redis),
):
    """
    Pause an active crawl job.
    Workers will pause claiming tasks from Redis stream without losing state.
    """
    crawl_uuid = resolve_crawl_uuid(crawl_id)
    stmt = select(Crawl).where(Crawl.id == crawl_uuid)
    res = await db.execute(stmt)
    crawl = res.scalar_one_or_none()

    if not crawl:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Crawl '{crawl_id}' not found.",
        )

    prev_status = crawl.status
    if prev_status not in ("running", "queued"):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Cannot pause crawl in '{prev_status}' state (must be 'queued' or 'running').",
        )

    # 1. Set Redis pause flag
    await redis.set(f"crawl:{crawl_id}:control:paused", "1", ex=86400)

    # 2. Update DB status
    crawl.status = "paused"
    await append_crawl_event(
        db,
        crawl_uuid,
        "crawl.status_changed",
        {"crawl_id": crawl_id, "from": prev_status, "to": "paused", "status": "paused"},
        redis=redis,
    )
    await db.commit()

    log.info("[LIFECYCLE] Paused crawl %s", crawl_id)

    return CrawlControlResponse(
        crawl_id=crawl_id,
        action="paused",
        previous_status=prev_status,
        current_status="paused",
        message=f"Crawl '{crawl_id}' paused successfully. Workers will hold current state.",
    )


@router.post("/{crawl_id}/resume", response_model=CrawlControlResponse)
async def resume_crawl(
    crawl_id: str,
    db: AsyncSession = Depends(get_db),
    redis: aioredis.Redis = Depends(get_redis),
):
    """
    Resume a paused crawl job.
    Clears the pause flag in Redis and restores active crawling.
    """
    crawl_uuid = resolve_crawl_uuid(crawl_id)
    stmt = select(Crawl).where(Crawl.id == crawl_uuid)
    res = await db.execute(stmt)
    crawl = res.scalar_one_or_none()

    if not crawl:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Crawl '{crawl_id}' not found.",
        )

    prev_status = crawl.status
    if prev_status != "paused":
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Cannot resume crawl in '{prev_status}' state (must be 'paused').",
        )

    # 1. Clear Redis pause flag
    await redis.delete(f"crawl:{crawl_id}:control:paused")

    # 2. Update DB status
    crawl.status = "running"
    await append_crawl_event(
        db,
        crawl_uuid,
        "crawl.status_changed",
        {"crawl_id": crawl_id, "from": prev_status, "to": "running", "status": "running"},
        redis=redis,
    )
    await db.commit()

    log.info("[LIFECYCLE] Resumed crawl %s", crawl_id)

    return CrawlControlResponse(
        crawl_id=crawl_id,
        action="resumed",
        previous_status=prev_status,
        current_status="running",
        message=f"Crawl '{crawl_id}' resumed successfully.",
    )


@router.post("/{crawl_id}/consolidate", response_model=CrawlControlResponse)
async def trigger_consolidation(
    crawl_id: str,
    db: AsyncSession = Depends(get_db),
    redis: aioredis.Redis = Depends(get_redis),
):
    """
    Explicitly trigger post-crawl consolidation and health scorecard rollup.
    Computes site scorecard metrics and transitions status to 'finished'
    (the single terminal spelling used by the database and every other
    response; previously this endpoint returned 'completed').
    """
    crawl_uuid = resolve_crawl_uuid(crawl_id)
    stmt = select(Crawl).where(Crawl.id == crawl_uuid)
    res = await db.execute(stmt)
    crawl = res.scalar_one_or_none()

    if not crawl:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Crawl '{crawl_id}' not found.",
        )

    prev_status = crawl.status

    # N4: a manual consolidate must not finalise a crawl whose results
    # are still draining — that is exactly how the premature finish
    # happened. Refuse while the shared drain gate is false. A crawl
    # that is already terminal may be re-consolidated (idempotent
    # re-finalisation, as before); the gate only guards live crawls.
    if prev_status not in TERMINAL_STATUSES:
        from app.persistence_support import crawl_fully_drained

        if not await crawl_fully_drained(redis, crawl_id):
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=(
                    f"Crawl '{crawl_id}' is still draining: the spider has "
                    "finished but not all pages and findings have been "
                    "persisted yet. Consolidation runs automatically once "
                    "the crawl is fully drained."
                ),
            )

    # Run consolidation engine
    report = await consolidate_crawl(db, crawl_uuid, crawl_id, redis=redis, trigger="api")

    # Release seed lock
    seed_fp = get_fingerprint(canonicalize_url(crawl.target_url))
    await redis.delete(f"lock:crawl:seed:{seed_fp}")

    return CrawlControlResponse(
        crawl_id=crawl_id,
        action="consolidated",
        previous_status=prev_status,
        current_status="finished",
        message=f"Crawl '{crawl_id}' consolidated successfully.",
        details=report,
    )


@router.post("/{crawl_id}/retry-failed", response_model=CrawlControlResponse)
async def retry_failed_tasks(
    crawl_id: str,
    db: AsyncSession = Depends(get_db),
    redis: aioredis.Redis = Depends(get_redis),
):
    """
    Replay failed tasks from the Dead Letter Queue (DLQ) back into the active task stream.
    Resets retry counters to 0.
    """
    crawl_uuid = resolve_crawl_uuid(crawl_id)
    stmt = select(Crawl).where(Crawl.id == crawl_uuid)
    res = await db.execute(stmt)
    crawl = res.scalar_one_or_none()

    if not crawl:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Crawl '{crawl_id}' not found.",
        )

    # 1. Fetch all DLQ tasks for this crawl from Postgres
    dlq_stmt = select(DeadLetterTask).where(DeadLetterTask.crawl_id == crawl_uuid)
    dlq_res = await db.execute(dlq_stmt)
    failed_tasks = dlq_res.scalars().all()

    _tasks_stream = tasks_key(crawl_id)
    requeued = 0

    for ft in failed_tasks:
        task_data = dict(ft.task_fields or {})
        task_data["retry_count"] = "0"
        task_data["url"] = ft.url
        task_data["domain"] = crawl.target_domain

        # Re-publish to active task stream
        await redis.xadd(_tasks_stream, task_data)
        requeued += 1
        await db.delete(ft)

    # 2. Drain the Redis DLQ stream as well. Previously retry-failed only
    #    requeued Postgres DLQ rows, while the persistence worker also
    #    consumes the Redis DLQ stream, so stream entries were never retried.
    #    Entries are read with XRANGE (no consumer-group claim) and removed
    #    with XDEL only after they are re-published.
    try:
        stream_entries = await redis.xrange(dlq_key(crawl_id))
    except Exception as exc:
        log.warning("[RETRY] Could not read Redis DLQ stream for %s: %s", crawl_id, exc)
        stream_entries = []
    for message_id, fields in stream_entries:
        task_data = {str(k): str(v) for k, v in (fields or {}).items()}
        task_data.setdefault("url", task_data.get("url") or "")
        if not task_data.get("url"):
            continue
        task_data["retry_count"] = "0"
        task_data.setdefault("domain", crawl.target_domain)
        await redis.xadd(_tasks_stream, task_data)
        await redis.xdel(dlq_key(crawl_id), message_id)
        requeued += 1

    if not failed_tasks and not stream_entries:
        return CrawlControlResponse(
            crawl_id=crawl_id,
            action="retried_failed",
            previous_status=crawl.status,
            current_status=crawl.status,
            message=f"No failed tasks found in DLQ for crawl '{crawl_id}'.",
            details={"requeued_count": 0},
        )

    # Adjust crawl counters and status
    crawl.pages_failed = max(0, crawl.pages_failed - requeued)
    if crawl.status in ("finished", "cancelled"):
        crawl.status = "running"

    await append_crawl_event(
        db,
        crawl_uuid,
        "crawl.tasks_retried",
        {"crawl_id": crawl_id, "requeued_count": requeued},
        redis=redis,
    )
    await db.commit()

    log.info("[LIFECYCLE] Requeued %d DLQ tasks for crawl %s", requeued, crawl_id)

    return CrawlControlResponse(
        crawl_id=crawl_id,
        action="retried_failed",
        previous_status=crawl.status,
        current_status=crawl.status,
        message=f"Successfully re-enqueued {requeued} failed tasks from DLQ back into the task stream.",
        details={"requeued_count": requeued},
    )
