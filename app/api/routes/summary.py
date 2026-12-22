"""
app/api/routes/summary.py
=========================
Endpoint for aggregated audit metrics and top findings summary.
"""

from __future__ import annotations

from typing import Dict
import redis.asyncio as aioredis
from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy import case, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import get_db, get_redis, resolve_crawl_uuid
from app.api.finding_response import fetch_page_urls, finding_response
from app.api.schemas import CrawlSummaryResponse
from app.crawl_progress import (
    elapsed_seconds,
    is_discovery_complete,
    live_pages_discovered,
)
from app.inventory import inventory_counts
from app.models.schema import AuditFinding, Crawl, Page

router = APIRouter()


@router.get("/{crawl_id}/summary", response_model=CrawlSummaryResponse)
async def get_crawl_summary(
    crawl_id: str,
    db: AsyncSession = Depends(get_db),
    redis: aioredis.Redis = Depends(get_redis),
):
    """
    Retrieve structured rollup summary of an audit crawl:
    aggregated category/severity breakdowns, pages affected, and top priority findings.
    """
    crawl_uuid = resolve_crawl_uuid(crawl_id)

    # 1. Fetch Crawl
    c_stmt = select(Crawl).where(Crawl.id == crawl_uuid)
    c_res = await db.execute(c_stmt)
    crawl = c_res.scalar_one_or_none()

    if not crawl:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Crawl '{crawl_id}' not found.",
        )

    # 2. Count total pages
    p_total_stmt = select(func.count(Page.id)).where(Page.crawl_id == crawl_uuid)
    p_total_res = await db.execute(p_total_stmt)
    pages_total = p_total_res.scalar_one() or 0

    # 3. Count pages with at least 1 finding
    p_issues_stmt = select(func.count(func.distinct(AuditFinding.page_id))).where(
        AuditFinding.crawl_id == crawl_uuid
    )
    p_issues_res = await db.execute(p_issues_stmt)
    pages_with_issues = p_issues_res.scalar_one() or 0

    # 4. Count findings by category
    cat_stmt = (
        select(AuditFinding.category, func.count(AuditFinding.id))
        .where(AuditFinding.crawl_id == crawl_uuid)
        .group_by(AuditFinding.category)
    )
    cat_res = await db.execute(cat_stmt)
    by_category: Dict[str, int] = {cat: count for cat, count in cat_res.all()}

    # Ensure standard categories exist
    for c in ("seo", "security", "performance", "accessibility"):
        by_category.setdefault(c, 0)

    # 5. Count findings by severity
    sev_stmt = (
        select(AuditFinding.severity, func.count(AuditFinding.id))
        .where(AuditFinding.crawl_id == crawl_uuid)
        .group_by(AuditFinding.severity)
    )
    sev_res = await db.execute(sev_stmt)
    by_severity: Dict[str, int] = {sev: count for sev, count in sev_res.all()}

    for s in ("critical", "warning", "info"):
        by_severity.setdefault(s, 0)

    # 6. Fetch top 5 findings (prioritizing critical severity)
    top_stmt = (
        select(AuditFinding)
        .where(AuditFinding.crawl_id == crawl_uuid)
        .order_by(
            # Ordering: critical -> warning -> info
            case(
                (AuditFinding.severity == "critical", 1),
                (AuditFinding.severity == "warning", 2),
                (AuditFinding.severity == "info", 3),
                else_=4,
            ),
            AuditFinding.detected_at.asc(),
        )
        .limit(5)
    )
    top_res = await db.execute(top_stmt)
    top_findings = top_res.scalars().all()

    top_page_urls = await fetch_page_urls(db, [f.page_id for f in top_findings])

    # Live progress, from the same corrected source as GET .../status: the
    # durable discovered count merged with the Redis discovery ledger.
    # Summary is also the MCP get_audit_summary backing, so a running crawl
    # reports real progress here instead of a stale/zero discovered count.
    workers_done = False
    try:
        workers_done = bool(await redis.get(f"crawl:{crawl_id}:control:workers_done"))
    except Exception:
        pass

    # Inventory accounting (N5), same source as GET .../status.
    counts = await inventory_counts(db, crawl_uuid=crawl_uuid)

    return CrawlSummaryResponse(
        crawl_id=crawl_id,
        target_url=crawl.target_url,
        status=crawl.status,
        pages_total=pages_total,
        pages_with_issues=pages_with_issues,
        finding_counts_by_category=by_category,
        finding_counts_by_severity=by_severity,
        top_findings=[finding_response(f, top_page_urls) for f in top_findings],
        pages_discovered=await live_pages_discovered(
            redis, crawl_id, crawl.pages_discovered or 0
        ),
        pages_processed=crawl.pages_processed or 0,
        pages_failed=crawl.pages_failed or 0,
        findings_count=sum(by_category.values()),
        discovery_complete=is_discovery_complete(crawl.status, workers_done),
        elapsed_seconds=elapsed_seconds(crawl.started_at, crawl.finished_at),
        pages_excluded=counts["excluded"],
        excluded_by_reason=counts["excluded_by_reason"],
        pages_queued=counts["queued"],
    )
