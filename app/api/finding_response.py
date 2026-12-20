"""
app/api/finding_response.py
===========================
Shared helpers for building ``AuditFindingResponse`` payloads with the
canonical ``page_url`` field.

``page_url`` is the URL of the finding's page row (joined via ``page_id``);
when the page row is missing it falls back to the finding's own ``url``
field, so the field is always populated on real code paths.
"""

from __future__ import annotations

from typing import Dict, Iterable, Optional

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.schemas import AuditFindingResponse
from app.models.schema import AuditFinding, Page


async def fetch_page_urls(
    db: AsyncSession, page_ids: Iterable[int]
) -> Dict[int, str]:
    """Batch-load ``{page_id: url}`` for the given page ids (one query)."""
    ids = sorted({pid for pid in page_ids if pid is not None})
    if not ids:
        return {}
    res = await db.execute(select(Page.id, Page.url).where(Page.id.in_(ids)))
    return {pid: url for pid, url in res.all()}


def finding_response(
    f: AuditFinding,
    page_urls: Optional[Dict[int, str]] = None,
) -> AuditFindingResponse:
    """Build an ``AuditFindingResponse`` with ``page_url`` resolved.

    ``page_urls`` maps page ids to page URLs (see :func:`fetch_page_urls`);
    when the finding's page is absent from the map, ``page_url`` falls back
    to the finding's own ``url`` field.
    """
    page_url = (page_urls or {}).get(f.page_id) or f.url
    return AuditFindingResponse(
        id=f.id,
        rule_id=f.rule_id,
        crawl_id=str(f.crawl_id),
        page_id=f.page_id,
        url=f.url,
        page_url=page_url,
        category=f.category,
        severity=f.severity,
        canvas_zone=f.canvas_zone,
        explanation=f.explanation,
        evidence=f.evidence or {},
        remediation=f.remediation,
        status=f.status,
        detected_at=f.detected_at,
    )
