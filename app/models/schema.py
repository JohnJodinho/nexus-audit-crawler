"""
app/models/schema.py
====================
SQLAlchemy async models for Phase 2 durable crawl state and dual-tier storage.
"""

from __future__ import annotations

import datetime
import uuid
from typing import Any, Dict, List, Optional

from sqlalchemy import (
    BigInteger,
    Boolean,
    Column,
    Computed,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    func,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB, TSVECTOR, UUID
from pgvector.sqlalchemy import Vector
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


class Base(DeclarativeBase):
    pass


class Crawl(Base):
    """
    Represents an overarching crawl execution job.
    """
    __tablename__ = "crawls"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    target_url: Mapped[str] = mapped_column(Text, nullable=False)
    target_domain: Mapped[str] = mapped_column(Text, nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="running")
    started_at: Mapped[datetime.datetime] = mapped_column(DateTime(timezone=True), default=func.now())
    finished_at: Mapped[Optional[datetime.datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    worker_count: Mapped[int] = mapped_column(Integer, default=1)
    pages_discovered: Mapped[int] = mapped_column(Integer, default=0)
    pages_processed: Mapped[int] = mapped_column(Integer, default=0)
    pages_failed: Mapped[int] = mapped_column(Integer, default=0)
    config: Mapped[Dict[str, Any]] = mapped_column(JSONB, default=dict)
    error: Mapped[Optional[str]] = mapped_column(Text, nullable=True)


    pages: Mapped[List[Page]] = relationship("Page", back_populates="crawl", cascade="all, delete-orphan")

    @property
    def consolidated_report(self) -> Optional[Dict[str, Any]]:
        """Return the compiled consolidation report if present in config."""
        return (self.config or {}).get("consolidation")




class Page(Base):
    """
    Represents a successfully scraped page with Appwrite blob storage pointers.
    """
    __tablename__ = "pages"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    crawl_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("crawls.id", ondelete="CASCADE"), nullable=False, index=True)
    url: Mapped[str] = mapped_column(Text, nullable=False)
    canonical_url: Mapped[str] = mapped_column(Text, nullable=False, index=True)
    path: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    status_code: Mapped[int] = mapped_column(Integer, default=200)
    extraction_methods: Mapped[List[str]] = mapped_column(ARRAY(String), default=list)

    # Blob pointers & metadata (Appwrite Storage)
    markdown_file_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    html_file_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    markdown_byte_size: Mapped[int] = mapped_column(Integer, default=0)
    markdown_token_count: Mapped[int] = mapped_column(Integer, default=0)
    summary: Mapped[Optional[str]] = mapped_column(Text, nullable=True)

    # Plain page text for Postgres full-text search (query layer Phase 1).
    # Written at persist time from the page Markdown; the backfill script
    # fills it for pages crawled before this column existed. Empty when a
    # page has no Markdown.
    search_text: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    # Stored generated column, English stemming only in Phase 1. The
    # expression must match migration 5 exactly, since a fresh database
    # gets this column from create_all while an existing one gets it
    # from the migration.
    search_vector: Mapped[Optional[Any]] = mapped_column(
        TSVECTOR,
        Computed(
            "to_tsvector('english', coalesce(search_text, ''))",
            persisted=True,
        ),
        nullable=True,
    )

    # Structured JSON Extractions
    json_state: Mapped[Optional[Dict[str, Any]]] = mapped_column(JSONB, nullable=True)
    hydration_state: Mapped[Optional[Dict[str, Any]]] = mapped_column(JSONB, nullable=True)
    xhr_payloads: Mapped[Optional[List[Dict[str, Any]]]] = mapped_column(JSONB, nullable=True)

    screenshot_file_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    fetched_at: Mapped[datetime.datetime] = mapped_column(DateTime(timezone=True), default=func.now())
    metadata_: Mapped[Dict[str, Any]] = mapped_column("metadata", JSONB, default=dict)

    crawl: Mapped[Crawl] = relationship("Crawl", back_populates="pages")
    contacts: Mapped[List[PageContact]] = relationship("PageContact", back_populates="page", cascade="all, delete-orphan")
    findings: Mapped[List["AuditFinding"]] = relationship("AuditFinding", back_populates="page", cascade="all, delete-orphan")

    __table_args__ = (
        UniqueConstraint("crawl_id", "canonical_url", name="uq_crawl_canonical_url"),
        # GIN index on the search vector only. A composite GIN index on
        # (crawl_id, search_vector) would need the btree_gin extension
        # for the uuid column, which is not installed, so Phase 1 keeps
        # the vector index alone and the crawl filter stays a btree lookup.
        Index("ix_pages_search_vector", "search_vector", postgresql_using="gin"),
    )


class PageChunk(Base):
    """One frozen-config chunk of a crawled page (query layer Phase 2).

    ``text`` is the embedded text: heading breadcrumb plus body, capped
    at 512 tokens and 2048 characters so it always fits the BGE service
    limits. ``embedding`` is a 768-dim BGE vector, NULL until the chunk
    is embedded (the persistence worker chunks at persist time; the
    backfill script and a later embed step fill vectors). ``embedding``
    is NULL on purpose, not zero-filled, so retrieval can tell embedded
    chunks from unembedded ones and degrade to BM25-only.

    ``search_vector`` is a stored generated tsvector over this chunk's
    own text only. It does not reference ``pages.search_text`` or
    ``pages.search_vector`` (Phase 1 migration 5), so migration 6 is
    self-contained; migration 5 runs immediately before it. The
    expression must match migration 6 exactly, since a fresh database
    gets the column from ``create_all`` while an existing one gets it
    from the migration.

    ``chunker_version`` stamps the chunking config that produced the
    chunk. A re-crawl replaces a page's chunks; the backfill script
    skips pages already chunked at the current version.
    """

    __tablename__ = "page_chunks"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    crawl_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("crawls.id", ondelete="CASCADE"), nullable=False, index=True
    )
    page_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("pages.id", ondelete="CASCADE"), nullable=False, index=True
    )
    chunk_index: Mapped[int] = mapped_column(Integer, nullable=False)
    chunker_version: Mapped[str] = mapped_column(String(32), nullable=False, default="phase2-v1")
    text: Mapped[str] = mapped_column(Text, nullable=False)
    heading_path: Mapped[List[str]] = mapped_column(ARRAY(String), default=list)
    breadcrumb: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    token_count: Mapped[int] = mapped_column(Integer, default=0)
    char_count: Mapped[int] = mapped_column(Integer, default=0)
    start_offset: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    end_offset: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    embedding: Mapped[Optional[Any]] = mapped_column(Vector(768), nullable=True)
    search_vector: Mapped[Optional[Any]] = mapped_column(
        TSVECTOR,
        Computed(
            "to_tsvector('english', coalesce(text, ''))",
            persisted=True,
        ),
        nullable=True,
    )
    created_at: Mapped[datetime.datetime] = mapped_column(
        DateTime(timezone=True), default=func.now()
    )

    page: Mapped[Page] = relationship("Page", backref="chunks")

    __table_args__ = (
        UniqueConstraint(
            "page_id", "chunk_index", "chunker_version",
            name="uq_page_chunk_version",
        ),
        Index("ix_page_chunks_crawl_page", "crawl_id", "page_id"),
        Index("ix_page_chunks_search_vector", "search_vector", postgresql_using="gin"),
    )


class GraphEntity(Base):
    """One distinct named entity in a crawl (Stage 4 graph node).

    ``name`` is the canonical name as first seen (leading article
    stripped, whitespace collapsed). Dedup is by (crawl_id, name,
    label), so the same person named on many pages is one node.
    ``label`` is PERSON or ORG. ``source`` is ner (small-model NER)
    or structure (team-page structure parsing). ``mention_count`` is
    the number of chunks that mention it, recomputed from the
    mentions table whenever a page is rebuilt. The table expression
    must match migration 7 exactly, since a fresh database gets it
    from ``create_all`` while an existing one gets it from the
    migration.
    """

    __tablename__ = "graph_entities"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    crawl_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("crawls.id", ondelete="CASCADE"), nullable=False, index=True
    )
    name: Mapped[str] = mapped_column(Text, nullable=False)
    label: Mapped[str] = mapped_column(String(16), nullable=False)
    source: Mapped[str] = mapped_column(String(16), nullable=False)
    mention_count: Mapped[int] = mapped_column(Integer, default=0)
    created_at: Mapped[datetime.datetime] = mapped_column(
        DateTime(timezone=True), default=func.now()
    )

    __table_args__ = (
        UniqueConstraint(
            "crawl_id", "name", "label",
            name="uq_graph_entity_crawl_name_label",
        ),
        Index("ix_graph_entities_crawl_name", "crawl_id", "name"),
    )


class GraphEntityMention(Base):
    """One entity occurrence in one chunk (Stage 4 graph evidence).

    Ties an entity to the chunks that mention it, so answers built
    from the graph can cite the chunk and page. One row per
    (entity, chunk) pair.
    """

    __tablename__ = "graph_entity_mentions"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    entity_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("graph_entities.id", ondelete="CASCADE"), nullable=False, index=True
    )
    crawl_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("crawls.id", ondelete="CASCADE"), nullable=False, index=True
    )
    page_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("pages.id", ondelete="CASCADE"), nullable=False, index=True
    )
    chunk_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("page_chunks.id", ondelete="CASCADE"), nullable=False, index=True
    )
    created_at: Mapped[datetime.datetime] = mapped_column(
        DateTime(timezone=True), default=func.now()
    )

    __table_args__ = (
        UniqueConstraint(
            "entity_id", "chunk_id",
            name="uq_graph_mention_entity_chunk",
        ),
    )


class GraphEdge(Base):
    """One relation between two entities in a crawl (Stage 4 graph edge).

    ``relation`` is co_occurs (two entities in the same chunk, one
    edge per unordered pair per crawl, weight is the shared chunk
    count, role is empty) or has_role (a PERSON with a role in an ORG,
    from team-page structure, one edge per person, org and role).
    Co-occurrence edges are stored with the lower entity id first so
    the pair is unordered. ``chunk_id`` and ``page_id`` are the
    evidence for the edge (the first chunk where the pair co-occurs,
    or the chunk the role was read from).
    """

    __tablename__ = "graph_edges"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    crawl_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("crawls.id", ondelete="CASCADE"), nullable=False, index=True
    )
    source_entity_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("graph_entities.id", ondelete="CASCADE"), nullable=False, index=True
    )
    target_entity_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("graph_entities.id", ondelete="CASCADE"), nullable=False, index=True
    )
    relation: Mapped[str] = mapped_column(String(16), nullable=False)
    role: Mapped[str] = mapped_column(Text, nullable=False, default="")
    weight: Mapped[int] = mapped_column(Integer, default=1)
    chunk_id: Mapped[Optional[int]] = mapped_column(
        BigInteger, ForeignKey("page_chunks.id", ondelete="CASCADE"), nullable=True
    )
    page_id: Mapped[Optional[int]] = mapped_column(
        BigInteger, ForeignKey("pages.id", ondelete="CASCADE"), nullable=True
    )
    created_at: Mapped[datetime.datetime] = mapped_column(
        DateTime(timezone=True), default=func.now()
    )

    __table_args__ = (
        UniqueConstraint(
            "crawl_id", "source_entity_id", "target_entity_id",
            "relation", "role",
            name="uq_graph_edge_pair",
        ),
    )


class SystemLog(Base):
    """One durable operational log row (Phase 3 Part B observability).

    For events that are not crawl-scoped and not API mutations: health
    history, SSE disconnects, worker/Appwrite failures, dispatch outcomes,
    login timings, consolidation runs, janitor reclaims. Retention is
    90 days (``app/api/maintenance.py``). ``details`` is redacted by
    construction in ``app/observability.py`` — no secret value may ever
    be stored here.
    """

    __tablename__ = "system_logs"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    created_at: Mapped[datetime.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), index=True
    )
    level: Mapped[str] = mapped_column(String(16), nullable=False)
    component: Mapped[str] = mapped_column(String(64), nullable=False)
    event_type: Mapped[str] = mapped_column(String(64), nullable=False)
    crawl_id: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True), nullable=True, index=True
    )
    request_id: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    message: Mapped[str] = mapped_column(Text, nullable=False)
    details: Mapped[Dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)

    __table_args__ = (
        Index("ix_system_logs_component_event", "component", "event_type", "created_at"),
        Index("ix_system_logs_level", "level", "created_at"),
    )


class PageContact(Base):
    """
    Extracted contact entity (email, phone) linked to a page.
    """
    __tablename__ = "page_contacts"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    page_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("pages.id", ondelete="CASCADE"), nullable=False, index=True)
    kind: Mapped[str] = mapped_column(String(16), nullable=False)  # 'email' or 'phone'
    value: Mapped[str] = mapped_column(Text, nullable=False, index=True)

    page: Mapped[Page] = relationship("Page", back_populates="contacts")


class AuditFinding(Base):
    """
    A single deterministic audit finding for a crawled page.

    ``id`` is the globally-unique instance key composed as ``"{page_id}:{rule_id}"``
    (e.g. ``"456:seo.missing_h1"``).  This is the key all WebMCP tools key off.

    ``rule_id`` is the reusable taxonomy code (``"seo.missing_h1"``) that can
    appear across many pages; ``id`` uniquely identifies this specific instance.

    ``canvas_zone`` is a **closed enum**: ``"nav"`` | ``"head"`` | ``"content"``
    | ``"footer"`` | ``"server"``.  ``"server"`` is used for response-level
    findings (security headers) that have no DOM position.

    ``status`` is seeded as ``"open"`` at write time.  Runtime state mutation
    (``pending_review``, ``approved``, ``rejected``) lives in the AuditMorph
    browser ``findingState`` dict and is **not** written back here until Phase 5.
    """
    __tablename__ = "audit_findings"

    id: Mapped[str] = mapped_column(Text, primary_key=True)
    # rule_id is the reusable taxonomy code; id is the unique per-page instance
    rule_id: Mapped[str] = mapped_column(Text, nullable=False, index=True)
    crawl_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("crawls.id", ondelete="CASCADE"), nullable=False, index=True
    )
    page_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("pages.id", ondelete="CASCADE"), nullable=False, index=True
    )
    url: Mapped[str] = mapped_column(Text, nullable=False)

    # Classification
    category: Mapped[str] = mapped_column(String(32), nullable=False)   # seo|security|performance|accessibility
    severity: Mapped[str] = mapped_column(String(16), nullable=False)   # critical|warning|info
    canvas_zone: Mapped[str] = mapped_column(String(16), nullable=False) # nav|head|content|footer|server

    # Human-readable description
    explanation: Mapped[str] = mapped_column(Text, nullable=False)

    # Evidence: {selector, observed, expected}
    evidence: Mapped[Dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)

    # Optional proposed fix: {proposed, confidence}
    remediation: Mapped[Optional[Dict[str, Any]]] = mapped_column(JSONB, nullable=True)

    # Seed state — only "open" is written here; runtime transitions live in AuditMorph findingState
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="open")

    detected_at: Mapped[datetime.datetime] = mapped_column(
        DateTime(timezone=True), default=func.now()
    )
    metadata_: Mapped[Dict[str, Any]] = mapped_column("finding_metadata", JSONB, default=dict)

    page: Mapped["Page"] = relationship("Page", back_populates="findings")

    __table_args__ = (
        UniqueConstraint("page_id", "rule_id", name="uq_page_rule"),
    )


class PageLink(Base):
    """
    Discovered link connection forming the crawl link graph.
    """
    __tablename__ = "page_links"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    crawl_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("crawls.id", ondelete="CASCADE"), nullable=False, index=True)
    from_page_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("pages.id", ondelete="CASCADE"), nullable=True)
    to_url: Mapped[str] = mapped_column(Text, nullable=False)
    canonical_to_url: Mapped[str] = mapped_column(Text, nullable=False)
    link_text: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    is_internal: Mapped[bool] = mapped_column(Boolean, default=True)

    __table_args__ = (
        UniqueConstraint("crawl_id", "from_page_id", "canonical_to_url", name="uq_crawl_link"),
    )


class UrlInventory(Base):
    """Queryable URL state collected during a crawl."""

    __tablename__ = "url_inventory"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    crawl_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("crawls.id", ondelete="CASCADE"), nullable=False
    )
    original_url: Mapped[str] = mapped_column(Text, nullable=False)
    normalized_url: Mapped[str] = mapped_column(Text, nullable=False)
    origin: Mapped[str] = mapped_column(Text, nullable=False)
    normalized_path: Mapped[str] = mapped_column(Text, nullable=False)
    query_parameters: Mapped[Dict[str, Any]] = mapped_column(JSONB, default=dict)
    page_id: Mapped[Optional[int]] = mapped_column(
        BigInteger, ForeignKey("pages.id", ondelete="SET NULL"), nullable=True
    )
    discovery_status: Mapped[str] = mapped_column(String(16), nullable=False, default="discovered")
    processing_status: Mapped[str] = mapped_column(String(16), nullable=False, default="queued")
    exclusion_reason: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    matched_rule_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    http_status: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    content_type: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    discovered_at: Mapped[datetime.datetime] = mapped_column(
        DateTime(timezone=True), default=func.now()
    )
    processed_at: Mapped[Optional[datetime.datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

    __table_args__ = (
        UniqueConstraint("crawl_id", "normalized_url", name="uq_inventory_crawl_url"),
        Index("ix_inventory_crawl_origin", "crawl_id", "origin"),
        Index("ix_inventory_crawl_path", "crawl_id", "normalized_path"),
        Index("ix_inventory_crawl_page", "crawl_id", "page_id"),
        Index("ix_inventory_crawl_processing", "crawl_id", "processing_status"),
    )


class DroppedTelemetry(Base):
    """
    Log of links dropped by boundary gates or duplicate filters.
    """
    __tablename__ = "dropped_telemetry"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    crawl_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("crawls.id", ondelete="CASCADE"), nullable=False, index=True)
    source_url: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    target_url: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    drop_reason: Mapped[str] = mapped_column(String(64), nullable=False)
    timestamp_utc: Mapped[datetime.datetime] = mapped_column(DateTime(timezone=True), default=func.now())


class DeadLetterTask(Base):
    """
    Tasks that permanently failed after MAX_RETRIES.
    """
    __tablename__ = "dead_letter_queue"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    crawl_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("crawls.id", ondelete="CASCADE"), nullable=False, index=True)
    url: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    dlq_reason: Mapped[str] = mapped_column(Text, nullable=False)
    task_fields: Mapped[Dict[str, Any]] = mapped_column(JSONB, default=dict)
    failed_at_utc: Mapped[datetime.datetime] = mapped_column(DateTime(timezone=True), default=func.now())


class CrawlApiEvent(Base):
    """Durable, replayable change notification for the management API."""

    __tablename__ = "crawl_api_events"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    crawl_id: Mapped[Optional[uuid.UUID]] = mapped_column(UUID(as_uuid=True), nullable=True, index=True)
    event_type: Mapped[str] = mapped_column(String(64), nullable=False)
    payload: Mapped[Dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    dedupe_key: Mapped[Optional[str]] = mapped_column(String(255), nullable=True, unique=True)
    created_at: Mapped[datetime.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), index=True
    )


class ApiActionAudit(Base):
    """One-year audit trail for authenticated API mutations."""

    __tablename__ = "api_action_audit"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    actor_subject: Mapped[str] = mapped_column(Text, nullable=False)
    actor_type: Mapped[str] = mapped_column(String(16), nullable=False)
    action: Mapped[str] = mapped_column(Text, nullable=False)
    crawl_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    finding_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    outcome: Mapped[str] = mapped_column(String(16), nullable=False)
    response_status: Mapped[int] = mapped_column(Integer, nullable=False)
    created_at: Mapped[datetime.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), index=True
    )


class ProcessedStreamMessage(Base):
    """Durable idempotency marker for a committed Redis persistence message."""

    __tablename__ = "processed_stream_messages"

    stream_name: Mapped[str] = mapped_column(Text, primary_key=True)
    message_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    processed_at: Mapped[datetime.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class ExportJob(Base):
    """Durable archive export job scoped to one crawl."""

    __tablename__ = "export_jobs"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    crawl_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("crawls.id", ondelete="CASCADE"), nullable=False, index=True
    )
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="queued")
    request: Mapped[Dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    result: Mapped[Dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    archive_file_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    error_code: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    error_message: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), index=True
    )
    completed_at: Mapped[Optional[datetime.datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )


class PreviewJob(Base):
    """Durable URL-selection preview job."""

    __tablename__ = "preview_jobs"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    crawl_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("crawls.id", ondelete="CASCADE"), nullable=False, index=True
    )
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="queued")
    request: Mapped[Dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    result: Mapped[Dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    error_code: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    error_message: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), index=True
    )
    completed_at: Mapped[Optional[datetime.datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )


class PreviewEvent(Base):
    """Replayable event emitted by a preview job."""

    __tablename__ = "preview_events"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    preview_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("preview_jobs.id", ondelete="CASCADE"), nullable=False, index=True
    )
    event_type: Mapped[str] = mapped_column(String(64), nullable=False)
    payload: Mapped[Dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    created_at: Mapped[datetime.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), index=True
    )


async def init_db(engine=None) -> None:
    """Apply the versioned schema migrations."""
    from app.db.migrations import run_migrations

    await run_migrations(engine)
