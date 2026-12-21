"""
app/api/routes/status.py
========================
Endpoint for polling crawl progress and determining next agent action.
"""

from __future__ import annotations

import redis.asyncio as aioredis
from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import get_db, get_redis, resolve_crawl_uuid
from app.api.schemas import CrawlStatusResponse
from app.crawl_progress import (
    elapsed_seconds,
    is_discovery_complete,
    live_pages_discovered,
)
from app.inventory import inventory_counts
from app.models.schema import AuditFinding, Crawl

router = APIRouter()


@router.get("/{crawl_id}/status", response_model=CrawlStatusResponse)
async def get_crawl_status(
    crawl_id: str,
    db: AsyncSession = Depends(get_db),
    redis: aioredis.Redis = Depends(get_redis),
):
    """
    Get runtime progress of an audit crawl with next recommended action for agents.
    """
    crawl_uuid = resolve_crawl_uuid(crawl_id)

    # Fetch Crawl record
    crawl_stmt = select(Crawl).where(Crawl.id == crawl_uuid)
    res = await db.execute(crawl_stmt)
    crawl = res.scalar_one_or_none()

    if not crawl:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Crawl '{crawl_id}' not found.",
        )

    # The workers-drained flag doubles as the discovery-complete signal: the
    # spider only discovers URLs while workers run, so once it is set no new
    # URL can appear even before consolidation runs. Read it once here and
    # reuse it for the auto-consolidation check below.
    workers_done = False
    try:
        workers_done = bool(await redis.get(f"crawl:{crawl_id}:control:workers_done"))
    except Exception:
        pass

    # Auto-consolidation fail-safe if workers have finished but status not yet finished
    if crawl.consolidated_report and crawl.status not in ("finished", "completed"):
        crawl.status = "finished"
    elif crawl.status not in ("finished", "completed", "failed", "cancelled"):
        try:
            # N4: workers_done alone is NOT a drain signal — it means the
            # spider finished producing results, not that persistence
            # finished consuming them. Consolidate only once the shared
            # drain gate holds (flag + task/persistence streams drained +
            # no locks), or a routine poll finalises the crawl while pages
            # are still unread in the results stream.
            from app.persistence_support import crawl_fully_drained

            if await crawl_fully_drained(redis, crawl_id):
                from app.consolidation import consolidate_crawl
                await consolidate_crawl(db, crawl_uuid, crawl_id, redis=redis)
                res = await db.execute(crawl_stmt)
                crawl = res.scalar_one_or_none()
        except Exception:
            pass

    # Count audit findings
    f_stmt = select(func.count(AuditFinding.id)).where(AuditFinding.crawl_id == crawl_uuid)
    f_res = await db.execute(f_stmt)
    findings_count = f_res.scalar_one() or 0

    # Inventory accounting (N5): processed / failed / excluded (by reason) /
    # still queued, from url_inventory. One indexed aggregate, so an
    # excluded URL is never hidden inside the queued bucket.
    counts = await inventory_counts(db, crawl_uuid=crawl_uuid)

    # Calculate progress and next action
    config = crawl.config or {}
    max_pages = config.get("max_pages", 15) or 15
    processed = crawl.pages_processed or 0

    # Determine runtime status
    current_status = crawl.status
    if current_status == "queued" and processed > 0:
        current_status = "running"
    if crawl.consolidated_report:
        current_status = "finished"

    # Live discovered count: the durable Postgres count merged with the
    # Redis discovery ledger (max of the two). Previously this read only
    # the DB column, which no code path ever wrote, so it was always 0
    # while pages were being processed (live bug, 20 Dec 2026).
    discovered = await live_pages_discovered(
        redis, crawl_id, crawl.pages_discovered or 0
    )

    if current_status in ("finished", "completed"):
        progress = 1.0
        next_action = "retrieve"
    elif current_status in ("failed", "cancelled"):
        progress = 1.0 if processed > 0 else 0.0
        next_action = "none"
    elif current_status in ("running", "queued", "paused", "draining", "consolidating"):
        # Real-time progress estimate. This stays max_pages-based (and is
        # capped at 0.95 while running): processed/discovered is NOT a
        # stable progress fraction, because discovery is still ongoing and
        # the fraction can fall as new URLs are found. Clients that want
        # the processed/discovered fraction can compute it from the two
        # counts; discovery_complete tells them whether discovered is a
        # final total yet.
        progress = min(0.95, round(processed / max_pages, 2)) if max_pages > 0 else 0.5
        next_action = "wait"
    else:
        progress = 0.0
        next_action = "none"

    return CrawlStatusResponse(
        crawl_id=crawl_id,
        status=current_status,
        pages_discovered=discovered,
        pages_processed=processed,
        pages_failed=crawl.pages_failed or 0,
        findings_count=findings_count,
        progress=progress,
        next_recommended_action=next_action,
        discovery_complete=is_discovery_complete(current_status, workers_done),
        elapsed_seconds=elapsed_seconds(crawl.started_at, crawl.finished_at),
        pages_excluded=counts["excluded"],
        excluded_by_reason=counts["excluded_by_reason"],
        pages_queued=counts["queued"],
    )
