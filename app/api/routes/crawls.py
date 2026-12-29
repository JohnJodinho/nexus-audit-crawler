"""
app/api/routes/crawls.py
========================
Endpoints for creating, listing, inspecting, and deleting crawl jobs.
Includes atomic distributed deduplication locks to prevent duplicate in-flight crawls.
"""

from __future__ import annotations

import datetime
import logging
import uuid
from typing import Optional
from urllib.parse import urlparse

import redis.asyncio as aioredis
from fastapi import APIRouter, Depends, HTTPException, Query, Response, status
from sqlalchemy import Text, cast, desc, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import get_db, get_redis, resolve_crawl_uuid
from app.api.event_log import append_crawl_event
from app.crawl_progress import live_pages_discovered
from app.api.schemas import (
    CrawlControlResponse,
    CrawlCreateRequest,
    CrawlCreateResponse,
    CrawlListItem,
    CrawlListResponse,
    CrawlResponse,
)
from app.api.url_patterns import (
    PATTERN_GRAMMAR_VERSION,
    normalize_pattern_list,
    validate_pattern_list,
)
from app.models.schema import (
    AuditFinding,
    Crawl,
    ExportJob,
    Page,
)
from app.orchestrator import publish_seed_url
from app.redis_client import (
    ensure_consumer_group,
    ensure_persist_consumer_groups,
)
from app.storage.appwrite_client import storage_client
from app.utils.flush_state import flush_crawl
from app.utils.github import dispatch_github_crawler
from app.utils.utilities import canonicalize_url, get_fingerprint



log = logging.getLogger("audit_crawler.api.crawls")

router = APIRouter()


def _validate_requested_patterns(
    payload: CrawlCreateRequest,
    *,
    target_origin: str,
) -> None:
    config = payload.config
    if config is None:
        return
    requested = bool(
        config.include_patterns
        or config.exclude_patterns
        or config.exclude_resource_types
    )
    if not requested:
        return
    issues = [
        *validate_pattern_list(
            config.include_patterns,
            field="config.include_patterns",
            target_origin=target_origin,
        ),
        *validate_pattern_list(
            config.exclude_patterns,
            field="config.exclude_patterns",
            target_origin=target_origin,
        ),
    ]
    if issues:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail={
                "code": "INVALID_URL_PATTERN",
                "message": "One or more URL patterns are invalid.",
                "errors": issues,
            },
        )
    return


@router.get("", response_model=CrawlListResponse)
async def list_crawls(
    domain: Optional[str] = Query(None, description="Filter by target domain"),
    status_filter: Optional[str] = Query(None, alias="status", description="Filter by crawl status"),
    limit: int = Query(20, ge=1, le=100, description="Page limit"),
    offset: int = Query(0, ge=0, description="Page offset"),
    db: AsyncSession = Depends(get_db),
):
    """List historical crawls with filtering, sorting, and pagination."""
    query = select(Crawl)
    count_query = select(func.count(Crawl.id))

    if domain:
        clean_domain = domain.strip().lower()
        query = query.where(Crawl.target_domain.ilike(f"%{clean_domain}%"))
        count_query = count_query.where(Crawl.target_domain.ilike(f"%{clean_domain}%"))

    if status_filter:
        clean_status = status_filter.strip().lower()
        query = query.where(Crawl.status == clean_status)
        count_query = count_query.where(Crawl.status == clean_status)

    total_res = await db.execute(count_query)
    total = total_res.scalar_one()

    query = query.order_by(desc(Crawl.started_at)).limit(limit).offset(offset)
    res = await db.execute(query)
    crawls = res.scalars().all()

    items = []
    for c in crawls:
        # Findings count rollup
        f_count_stmt = select(func.count(AuditFinding.id)).where(AuditFinding.crawl_id == c.id)
        f_count_res = await db.execute(f_count_stmt)
        findings_count = f_count_res.scalar_one()

        items.append(
            CrawlListItem(
                id=str(c.id),
                target_url=c.target_url,
                target_domain=c.target_domain,
                status=c.status,
                started_at=c.started_at,
                finished_at=c.finished_at,
                pages_processed=c.pages_processed,
                pages_failed=c.pages_failed,
                findings_count=findings_count,
            )
        )

    return CrawlListResponse(total=total, limit=limit, offset=offset, crawls=items)


@router.post("", response_model=CrawlCreateResponse, status_code=status.HTTP_201_CREATED)
async def create_crawl(
    payload: CrawlCreateRequest,
    response: Response,
    db: AsyncSession = Depends(get_db),
    redis: aioredis.Redis = Depends(get_redis),
):
    """
    Trigger a new deterministic audit crawl.
    Guarantees end-to-end idempotency via distributed Redis seed locks and active crawl checks.

    A duplicate request for an already-active crawl returns HTTP 200 with
    ``is_duplicate=true`` (not 201): the crawl already exists, nothing new
    was created.
    """
    raw_url = str(payload.url).strip()
    if not raw_url.startswith(("http://", "https://")):
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="URL must start with http:// or https://",
        )

    canonical = canonicalize_url(raw_url)
    domain = urlparse(canonical).netloc.lower()
    if not domain:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="Could not determine domain from URL.",
        )

    target_origin = urlparse(canonical)._replace(
        path="",
        query="",
        fragment="",
    ).geturl()
    _validate_requested_patterns(payload, target_origin=target_origin)

    seed_fp = get_fingerprint(canonical)
    lock_key = f"lock:crawl:seed:{seed_fp}"

    cfg = payload.config.model_dump() if payload.config else {}
    if cfg.get("include_patterns") or cfg.get("exclude_patterns"):
        cfg["include_patterns"] = normalize_pattern_list(
            cfg["include_patterns"],
            target_origin=target_origin,
        )
        cfg["exclude_patterns"] = normalize_pattern_list(
            cfg["exclude_patterns"],
            target_origin=target_origin,
        )
        cfg["pattern_grammar_version"] = PATTERN_GRAMMAR_VERSION
    elif cfg.get("exclude_resource_types"):
        cfg["pattern_grammar_version"] = PATTERN_GRAMMAR_VERSION
    if cfg.get("pattern_grammar_version"):
        cfg["target_origin"] = target_origin
    worker_count = cfg.get("worker_count", 2)

    if worker_count > 4:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=f"worker_count ({worker_count}) exceeds the maximum allowed limit of 4 to stay within the free runner concurrency cap.",
        )

    # 1. Concurrency & Deduplication Protection
    # Check if an active crawl is already in-flight for this domain
    active_stmt = select(Crawl).where(
        Crawl.target_domain == domain,
        Crawl.status.in_(["queued", "running", "paused"]),
    ).order_by(desc(Crawl.started_at))
    active_res = await db.execute(active_stmt)
    existing_active_crawl = active_res.scalars().first()

    if existing_active_crawl:
        existing_id_alias = existing_active_crawl.config.get("crawl_id", str(existing_active_crawl.id))
        log.info(
            "[DEDUP] Intercepted duplicate crawl request for %s. Active crawl ID: %s (status: %s)",
            canonical,
            existing_id_alias,
            existing_active_crawl.status,
        )
        response.status_code = status.HTTP_200_OK
        return CrawlCreateResponse(
            crawl_id=existing_id_alias,
            status=existing_active_crawl.status,
            is_duplicate=True,
            existing_crawl_id=str(existing_active_crawl.id),
            message=f"An active crawl ({existing_id_alias}) is already in-flight for {domain}. Returning existing crawl instance.",
        )

    # 2. Acquire short-lived atomic distributed lock during creation
    crawl_id_str = payload.crawl_id.strip() if payload.crawl_id else f"crawl-{uuid.uuid4().hex[:12]}"
    acquired = await redis.set(lock_key, crawl_id_str, nx=True, ex=300)

    if not acquired:
        active_val = await redis.get(lock_key)
        log.warning("[DEDUP] Concurrent crawl initialization locked for %s: %s", canonical, active_val)
        response.status_code = status.HTTP_200_OK
        return CrawlCreateResponse(
            crawl_id=str(active_val or crawl_id_str),
            status="queued",
            is_duplicate=True,
            existing_crawl_id=str(active_val),
            message=f"Crawl initialization currently in progress for {domain}.",
        )

    crawl_uuid = resolve_crawl_uuid(crawl_id_str)
    cfg["crawl_id"] = crawl_id_str

    # 3. Ensure consumer groups exist in Redis
    await ensure_consumer_group(redis, crawl_id_str)
    await ensure_persist_consumer_groups(redis, crawl_id_str)

    # 4. Persist Crawl row in Postgres
    # The seed URL is discovered at creation: pages_discovered starts at 1
    # (it is the first entry in the Redis discovery ledger, added by
    # publish_seed_url below). Previously this started at 0 and no code path
    # ever raised it, so the status endpoint reported 0 discovered for the
    # whole crawl (live bug, 20 Dec 2026).
    crawl = Crawl(
        id=crawl_uuid,
        target_url=canonical,
        target_domain=domain,
        status="queued",
        started_at=datetime.datetime.now(datetime.UTC),
        worker_count=worker_count,
        pages_discovered=1,
        config=cfg,
    )
    db.add(crawl)
    await append_crawl_event(
        db,
        crawl_uuid,
        "crawl.created",
        {"crawl_id": crawl_id_str, "status": "queued"},
        redis=redis,
    )
    await db.commit()

    # 5. Publish seed URL to Redis task stream
    await publish_seed_url(
        redis=redis,
        url=canonical,
        domain=domain,
        crawl_id=crawl_id_str,
        depth=0,
        pattern_config=cfg,
    )

    # 6. Immediately attach persistence and embedding consumers on
    # Render to listen for results, so the first pages do not wait for
    # the manager 8 second discovery loop.
    from app.api.app import spawn_embed_consumer_for_crawl, spawn_persistence_consumer_for_crawl
    spawn_persistence_consumer_for_crawl(crawl_id_str)
    spawn_embed_consumer_for_crawl(crawl_id_str)

    # 7. Automatically dispatch ephemeral crawler workers to GitHub Actions
    dispatched = await dispatch_github_crawler(
        crawl_id=crawl_id_str,
        seed_url=canonical,
        max_pages=cfg.get("max_pages", 15),
        max_depth=cfg.get("max_depth", 2),
        worker_count=worker_count,
    )

    # 8. Fallback / Immediate Processing: If GitHub Actions was not dispatched (e.g. no GITHUB_TOKEN configured),
    # launch the background worker coroutine directly inside this container so it starts crawling immediately!
    if not dispatched:
        import asyncio
        from app.main import run_workers_for_crawl
        log.info("[CRAWL_API] Spawning in-process background workers for %s...", crawl_id_str)
        asyncio.create_task(run_workers_for_crawl(crawl_id=crawl_id_str, worker_count=worker_count))

    # Phase 3 Part B (W-6): one row per create with the dispatch outcome
    # and the backend Redis host (redacted) at seed time — the one-query
    # R-0 detector (FM-01): a crawl whose dispatch succeeded but which
    # never processes pages, with a worker/backend Redis host mismatch.
    from app.observability import emit_event
    from app.redis_client import redacted_redis_url

    emit_event(
        "INFO", "dispatch", "crawl_dispatch",
        f"Crawl {crawl_id_str} dispatch: {'github' if dispatched else 'in_process'}.",
        details={
            "crawl_id": crawl_id_str,
            "dispatch": "github" if dispatched else "in_process",
            "worker_count": worker_count,
            "redis_host": redacted_redis_url(),
        },
        crawl_id=crawl_uuid,
    )

    msg = (
        f"Crawl {crawl_id_str} enqueued and auto-dispatched to GitHub Actions for {canonical}"
        if dispatched
        else f"Crawl {crawl_id_str} enqueued and active background workers spawned for {canonical}"
    )


    return CrawlCreateResponse(
        crawl_id=crawl_id_str,
        status="queued",
        message=msg,
        is_duplicate=False,
    )



@router.get("/{crawl_id}", response_model=CrawlResponse)
async def get_crawl(
    crawl_id: str,
    db: AsyncSession = Depends(get_db),
    redis: aioredis.Redis = Depends(get_redis),
):
    """Retrieve top-level details of a specific crawl job."""
    crawl_uuid = resolve_crawl_uuid(crawl_id)
    stmt = select(Crawl).where(Crawl.id == crawl_uuid)
    res = await db.execute(stmt)
    crawl = res.scalar_one_or_none()

    if not crawl:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Crawl '{crawl_id}' not found.",
        )

    # Auto-consolidation fail-safe if workers have finished but status not yet finished
    if crawl.consolidated_report and crawl.status not in ("finished", "completed"):
        crawl.status = "finished"
    elif crawl.status not in ("finished", "completed", "failed", "cancelled"):
        try:
            # N4: workers_done alone is NOT a drain signal — it means the
            # spider finished producing results, not that persistence
            # finished consuming them. Consolidate only once the shared
            # drain gate holds (flag + task/persistence streams drained +
            # no locks).
            from app.persistence_support import crawl_fully_drained

            if await crawl_fully_drained(redis, crawl_id):
                from app.consolidation import consolidate_crawl
                await consolidate_crawl(db, crawl_uuid, crawl_id, redis=redis)
                res = await db.execute(stmt)
                crawl = res.scalar_one_or_none()
        except Exception:
            pass

    # Ensure status is running if pages processed > 0
    current_status = crawl.status
    if current_status == "queued" and (crawl.pages_processed or 0) > 0:
        current_status = "running"
    if crawl.consolidated_report:
        current_status = "finished"

    return CrawlResponse(
        id=str(crawl.id),
        target_url=crawl.target_url,
        target_domain=crawl.target_domain,
        status=current_status,
        started_at=crawl.started_at,
        finished_at=crawl.finished_at,
        worker_count=crawl.worker_count,
        # Same live source as GET .../status: durable count merged with the
        # Redis discovery ledger, so this is never stuck at 0 mid-crawl.
        pages_discovered=await live_pages_discovered(
            redis, crawl_id, crawl.pages_discovered or 0
        ),
        pages_processed=crawl.pages_processed,
        pages_failed=crawl.pages_failed,
        config=crawl.config or {},
        consolidated_report=crawl.consolidated_report,
        error=crawl.error,
    )


@router.delete("/{crawl_id}", response_model=CrawlControlResponse)
async def delete_crawl(
    crawl_id: str,
    db: AsyncSession = Depends(get_db),
    redis: aioredis.Redis = Depends(get_redis),
):
    """
    Delete a crawl job and its DB records and Redis keys, and purge its
    Appwrite blobs that no surviving crawl or export still references.

    Markdown file IDs are content-addressed and shared across crawls (612
    pages referenced only 320 distinct IDs live), so a blob is deleted only
    when no surviving page or export job references it; shared blobs are
    kept. HTML blobs are purged by the ``pages.html_file_id`` column (added
    in migration 2; rows predating it fall back to ``metadata.html_file_id``).
    XHR/hydration offload blobs are purged by their ``_appwrite_file_id``
    pointers. A blob whose delete fails is logged and reported, not hidden.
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

    # 1. Collect this crawl's blob pointers BEFORE the ORM cascade deletes
    #    the rows (and record which ones survive via other crawls/exports).
    pages_res = await db.execute(select(Page).where(Page.crawl_id == crawl_uuid))
    doomed_pages = pages_res.scalars().all()
    blob_ids: set[str] = set()
    for page in doomed_pages:
        for file_id in (
            page.markdown_file_id,
            getattr(page, "html_file_id", None),
            (page.metadata_ or {}).get("html_file_id"),
            page.screenshot_file_id,
        ):
            if file_id:
                blob_ids.add(file_id)
        for state in (page.xhr_payloads, page.hydration_state):
            if isinstance(state, dict) and state.get("_appwrite_file_id"):
                blob_ids.add(state["_appwrite_file_id"])
            elif isinstance(state, list):
                for item in state:
                    if isinstance(item, dict) and item.get("_appwrite_file_id"):
                        blob_ids.add(item["_appwrite_file_id"])
    exports_res = await db.execute(select(ExportJob).where(ExportJob.crawl_id == crawl_uuid))
    doomed_exports = exports_res.scalars().all()
    for job in doomed_exports:
        if job.archive_file_id:
            blob_ids.add(job.archive_file_id)

    # 2. Cascade delete all DB children
    await append_crawl_event(
        db,
        crawl_uuid,
        "crawl.deleted",
        {"crawl_id": crawl_id, "previous_status": prev_status},
        redis=redis,
    )
    # ORM cascade takes care of Page, AuditFinding, PageContact, DeadLetterTask, DroppedTelemetry
    await db.delete(crawl)
    await db.commit()

    # 3. Flush all Redis keys scoped to this crawl ID
    await flush_crawl(crawl_id, redis=redis)

    # 4. Clean up lock keys
    seed_fp = get_fingerprint(canonicalize_url(crawl.target_url))
    await redis.delete(f"lock:crawl:seed:{seed_fp}")

    # 5. Purge Appwrite blobs no surviving row references. A blob shared
    #    with a surviving crawl/export is kept (refcount > 0).
    purged: list[str] = []
    retained: list[str] = []
    failed: list[str] = []
    for file_id in sorted(blob_ids):
        surviving = (
            await db.execute(
                select(func.count(Page.id)).where(
                    Page.markdown_file_id == file_id,
                )
            )
        ).scalar_one()
        if surviving == 0:
            surviving += (
                await db.execute(
                    select(func.count(Page.id)).where(
                        Page.html_file_id == file_id,
                    )
                )
            ).scalar_one()
        if surviving == 0:
            surviving += (
                await db.execute(
                    select(func.count(Page.id)).where(
                        Page.screenshot_file_id == file_id,
                    )
                )
            ).scalar_one()
        if surviving == 0:
            surviving += (
                await db.execute(
                    select(func.count(ExportJob.id)).where(
                        ExportJob.archive_file_id == file_id,
                    )
                )
            ).scalar_one()
        if surviving == 0:
            # XHR/hydration offload pointers live inside JSONB, not in a
            # column; check the serialised payloads of surviving pages.
            surviving += (
                await db.execute(
                    select(func.count(Page.id)).where(
                        or_(
                            cast(Page.xhr_payloads, Text).like(f"%{file_id}%"),
                            cast(Page.hydration_state, Text).like(f"%{file_id}%"),
                        )
                    )
                )
            ).scalar_one()
        if surviving:
            retained.append(file_id)
            continue
        try:
            await storage_client.delete_file(file_id)
            purged.append(file_id)
        except Exception as exc:
            log.error("[PURGE] Failed to delete Appwrite blob %s: %s", file_id, exc)
            failed.append(file_id)

    log.info(
        "[PURGE] Deleted crawl %s (%s); purged %d Appwrite blob(s), retained %d shared, %d failed.",
        crawl_id,
        crawl_uuid,
        len(purged),
        len(retained),
        len(failed),
    )

    return CrawlControlResponse(
        crawl_id=crawl_id,
        action="deleted",
        previous_status=prev_status,
        current_status="deleted",
        message=(
            f"Crawl '{crawl_id}' and all associated pages, findings, telemetry, "
            f"and Redis keys were permanently purged; {len(purged)} Appwrite blob(s) "
            f"deleted, {len(retained)} shared blob(s) retained, {len(failed)} failed."
        ),
        details={
            "status": "purged",
            "blobs_purged": len(purged),
            "blobs_retained_shared": len(retained),
            "blobs_failed": len(failed),
        },
    )
