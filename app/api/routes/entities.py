"""Entity graph read endpoints for the query layer (Stage 4).

GET /api/crawls/{crawl_id}/entities lists the distinct PERSON and
ORG entities found in a crawl, with their mention counts. GET
/api/crawls/{crawl_id}/entities/graph returns the full entity graph:
nodes with mention counts and edges (co_occurs and has_role) with
the entity names resolved, so the console, the ask endpoint and MCP
can traverse it without joining tables themselves.

Read only. Entities are written by the embed worker after persist
and by the backfill script, never by these endpoints.
"""

from __future__ import annotations

import logging

from fastapi import APIRouter, Depends, Query
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import get_db
from app.api.routes.inspection import _require_crawl
from app.models.schema import GraphEdge, GraphEntity, GraphEntityMention

log = logging.getLogger("audit_crawler.entities")

router = APIRouter()


@router.get("/{crawl_id}/entities")
async def list_entities(
    crawl_id: str,
    limit: int = Query(100, ge=1, le=1000),
    db: AsyncSession = Depends(get_db),
):
    """Distinct entities in a crawl, most mentioned first."""
    crawl_uuid = await _require_crawl(db, crawl_id)
    rows = (
        await db.execute(
            select(GraphEntity)
            .where(GraphEntity.crawl_id == crawl_uuid)
            .order_by(
                GraphEntity.mention_count.desc(),
                GraphEntity.name.asc(),
            )
            .limit(limit)
        )
    ).scalars().all()
    return {
        "crawl_id": crawl_id,
        "total_entities": len(rows),
        "entities": [
            {
                "id": int(row.id),
                "name": row.name,
                "label": row.label,
                "source": row.source,
                "mention_count": int(row.mention_count),
            }
            for row in rows
        ],
    }


@router.get("/{crawl_id}/entities/graph")
async def get_entity_graph(
    crawl_id: str,
    db: AsyncSession = Depends(get_db),
):
    """Entity graph for a crawl: nodes and edges with names resolved."""
    crawl_uuid = await _require_crawl(db, crawl_id)
    entities = (
        await db.execute(
            select(GraphEntity).where(GraphEntity.crawl_id == crawl_uuid)
        )
    ).scalars().all()
    by_id = {int(row.id): row for row in entities}
    edges = (
        await db.execute(
            select(GraphEdge).where(GraphEdge.crawl_id == crawl_uuid)
        )
    ).scalars().all()
    nodes = [
        {
            "id": int(row.id),
            "name": row.name,
            "label": row.label,
            "source": row.source,
            "mention_count": int(row.mention_count),
        }
        for row in entities
    ]
    edge_list = []
    for edge in edges:
        source = by_id.get(int(edge.source_entity_id))
        target = by_id.get(int(edge.target_entity_id))
        if source is None or target is None:
            continue
        edge_list.append(
            {
                "source": source.name,
                "source_label": source.label,
                "target": target.name,
                "target_label": target.label,
                "relation": edge.relation,
                "role": edge.role or "",
                "weight": int(edge.weight),
                "chunk_id": int(edge.chunk_id) if edge.chunk_id else None,
                "page_id": int(edge.page_id) if edge.page_id else None,
            }
        )
    return {
        "crawl_id": crawl_id,
        "total_nodes": len(nodes),
        "total_edges": len(edge_list),
        "nodes": nodes,
        "edges": edge_list,
    }


@router.get("/{crawl_id}/entities/{entity_id}/mentions")
async def list_entity_mentions(
    crawl_id: str,
    entity_id: int,
    db: AsyncSession = Depends(get_db),
):
    """Chunks and pages that mention one entity, for citations."""
    crawl_uuid = await _require_crawl(db, crawl_id)
    rows = (
        await db.execute(
            select(GraphEntityMention)
            .where(
                GraphEntityMention.crawl_id == crawl_uuid,
                GraphEntityMention.entity_id == entity_id,
            )
            .order_by(GraphEntityMention.chunk_id.asc())
        )
    ).scalars().all()
    return {
        "crawl_id": crawl_id,
        "entity_id": entity_id,
        "total_mentions": len(rows),
        "mentions": [
            {
                "chunk_id": int(row.chunk_id),
                "page_id": int(row.page_id),
            }
            for row in rows
        ],
    }
