"""URL inventory normalization and persistence helpers."""

from __future__ import annotations

import datetime
from typing import Any
from urllib.parse import parse_qsl, urlsplit

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy import Select, and_, case, func, select

from app.models.schema import UrlInventory
from app.utils.utilities import canonicalize_url


def inventory_values(
    *,
    crawl_uuid,
    original_url: str,
    discovery_status: str,
    processing_status: str,
    exclusion_reason: str | None = None,
    matched_rule_id: str | None = None,
    page_id: int | None = None,
    http_status: int | None = None,
    content_type: str | None = None,
) -> dict[str, Any]:
    """Build the normalized columns shared by all inventory writes."""
    normalized_url = canonicalize_url(original_url)
    parsed = urlsplit(normalized_url)
    origin = f"{parsed.scheme}://{parsed.netloc}"
    return {
        "crawl_id": crawl_uuid,
        "original_url": original_url,
        "normalized_url": normalized_url,
        "origin": origin,
        "normalized_path": parsed.path or "/",
        "query_parameters": dict(parse_qsl(parsed.query, keep_blank_values=True)),
        "discovery_status": discovery_status,
        "processing_status": processing_status,
        "exclusion_reason": exclusion_reason,
        "matched_rule_id": matched_rule_id,
        "page_id": page_id,
        "http_status": http_status,
        "content_type": content_type,
        "processed_at": (
            datetime.datetime.now(datetime.UTC)
            if processing_status in {"processed", "failed", "excluded", "unavailable"}
            else None
        ),
    }


async def upsert_inventory(
    session,
    *,
    crawl_uuid,
    original_url: str,
    discovery_status: str,
    processing_status: str,
    exclusion_reason: str | None = None,
    matched_rule_id: str | None = None,
    page_id: int | None = None,
    http_status: int | None = None,
    content_type: str | None = None,
) -> None:
    """Insert or advance one crawl URL without duplicating normalized URLs."""
    values = inventory_values(
        crawl_uuid=crawl_uuid,
        original_url=original_url,
        discovery_status=discovery_status,
        processing_status=processing_status,
        exclusion_reason=exclusion_reason,
        matched_rule_id=matched_rule_id,
        page_id=page_id,
        http_status=http_status,
        content_type=content_type,
    )
    insert_statement = insert(UrlInventory).values(**values)
    excluded = insert_statement.excluded
    update_values = {
        key: value
        for key, value in values.items()
        if key not in {"crawl_id", "normalized_url", "original_url", "discovered_at"}
    }
    stale_queued_update = and_(
        excluded.processing_status == "queued",
        UrlInventory.processing_status.in_(
            {"processed", "failed", "excluded", "unavailable"}
        ),
    )
    for key in (
        "discovery_status",
        "processing_status",
        "exclusion_reason",
        "matched_rule_id",
        "http_status",
        "content_type",
    ):
        update_values[key] = case(
            (stale_queued_update, getattr(UrlInventory, key)),
            else_=getattr(excluded, key),
        )
    update_values["page_id"] = func.coalesce(excluded.page_id, UrlInventory.page_id)
    update_values["processed_at"] = func.coalesce(
        excluded.processed_at, UrlInventory.processed_at
    )
    statement = insert_statement.on_conflict_do_update(
        constraint="uq_inventory_crawl_url",
        set_=update_values,
    )
    await session.execute(statement)


def candidate_inventory_query(
    *,
    crawl_uuid,
    origin: str | None = None,
    path_prefix: str | None = None,
) -> Select:
    """Build an indexed-first inventory query for later selection services."""
    statement = select(UrlInventory).where(UrlInventory.crawl_id == crawl_uuid)
    if origin:
        statement = statement.where(UrlInventory.origin == origin)
    if path_prefix:
        statement = statement.where(UrlInventory.normalized_path.startswith(path_prefix))
    return statement


async def inventory_counts(session, *, crawl_uuid) -> dict[str, Any]:
    """
    Aggregate one crawl's inventory rows by processing status.

    Single source for the processed / failed / excluded (by reason) /
    still-queued accounting shown by ``GET .../status``,
    ``GET .../summary`` and the consolidation report. The counts come from
    ``url_inventory``, so an excluded URL is never hidden inside the queued
    bucket (N5: 45 depth-dropped URLs sat in ``queued`` on a finished
    crawl because no code path ever moved them to a terminal state).

    ``queued`` counts ``queued`` + ``processing``. Every row still waiting
    for work. ``excluded_by_reason`` maps each ``exclusion_reason`` to its
    row count (``MAX_DEPTH_REACHED``, ``MAX_PAGES_REACHED``, ...).
    """
    statement = (
        select(
            UrlInventory.processing_status,
            UrlInventory.exclusion_reason,
            func.count(),
        )
        .where(UrlInventory.crawl_id == crawl_uuid)
        .group_by(UrlInventory.processing_status, UrlInventory.exclusion_reason)
    )
    result = await session.execute(statement)
    counts: dict[str, Any] = {
        "processed": 0,
        "failed": 0,
        "excluded": 0,
        "queued": 0,
        "excluded_by_reason": {},
    }
    for status_value, reason, n in result.all():
        if status_value == "processed":
            counts["processed"] += n
        elif status_value == "failed":
            counts["failed"] += n
        elif status_value == "excluded":
            counts["excluded"] += n
            if reason:
                by_reason = counts["excluded_by_reason"]
                by_reason[reason] = by_reason.get(reason, 0) + n
        elif status_value in {"queued", "processing"}:
            counts["queued"] += n
    return counts
