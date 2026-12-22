"""
app/api/schemas.py
==================
Pydantic schemas for request validation, structured API responses, and lifecycle operations.
"""

from __future__ import annotations

import datetime
from typing import Any, Dict, List, Literal, Optional
from pydantic import BaseModel, Field


# ---------------------------------------------------------------------------
# Crawl Configuration & Creation Schemas
# ---------------------------------------------------------------------------

class CrawlConfig(BaseModel):
    max_pages: int = Field(default=15, ge=1, le=1000)
    max_depth: int = Field(default=2, ge=0, le=10)
    worker_count: int = Field(
        default=2,
        ge=1,
        le=4,
        description="Worker concurrency count (must be between 1 and 4 to stay within free concurrency limits).",
    )
    categories: Optional[List[str]] = None
    include_patterns: List[str] = Field(
        default_factory=list,
        description="Version 1 URL glob patterns to include; unavailable until crawl matching is implemented.",
    )
    exclude_patterns: List[str] = Field(
        default_factory=list,
        description="Version 1 URL glob patterns to exclude; unavailable until crawl matching is implemented.",
    )
    exclude_resource_types: List[
        Literal["image", "document", "stylesheet", "script", "font", "media"]
    ] = Field(
        default_factory=list,
        description="Resource classes excluded before content processing; unavailable until crawl matching is implemented.",
    )


class CrawlCreateRequest(BaseModel):
    url: str = Field(..., description="Target seed URL to crawl and audit.")
    crawl_id: Optional[str] = Field(default=None, description="Optional custom crawl ID.")
    config: Optional[CrawlConfig] = Field(default_factory=CrawlConfig)


class CrawlCreateResponse(BaseModel):
    crawl_id: str
    status: str
    message: str
    is_duplicate: bool = False
    existing_crawl_id: Optional[str] = None


class ExportRequest(BaseModel):
    scope: Optional[str] = None
    format: Literal["markdown", "html", "text"] = "markdown"
    include_patterns: List[str] = Field(default_factory=list)
    exclude_patterns: List[str] = Field(default_factory=list)
    exclude_resource_types: List[
        Literal["image", "document", "stylesheet", "script", "font", "media"]
    ] = Field(default_factory=list)
    include_assets: bool = False
    include_metadata: bool = True
    include_manifest: bool = True


class JobResponse(BaseModel):
    job_id: str
    crawl_id: str
    status: str


class ExportStatusResponse(JobResponse):
    result: Dict[str, Any] = Field(default_factory=dict)
    error_code: Optional[str] = None
    error_message: Optional[str] = None


class PreviewStatusResponse(JobResponse):
    result: Dict[str, Any] = Field(default_factory=dict)
    error_code: Optional[str] = None
    error_message: Optional[str] = None


# ---------------------------------------------------------------------------
# Crawl Inspection & History Schemas
# ---------------------------------------------------------------------------

class CrawlResponse(BaseModel):
    id: str
    target_url: str
    target_domain: str
    status: str
    started_at: Optional[datetime.datetime] = None
    finished_at: Optional[datetime.datetime] = None
    worker_count: int = 1
    pages_discovered: int = 0
    pages_processed: int = 0
    pages_failed: int = 0
    config: Dict[str, Any] = Field(default_factory=dict)
    consolidated_report: Optional[Dict[str, Any]] = None
    error: Optional[str] = None


class CrawlListItem(BaseModel):
    id: str
    target_url: str
    target_domain: str
    status: str
    started_at: Optional[datetime.datetime] = None
    finished_at: Optional[datetime.datetime] = None
    pages_processed: int = 0
    pages_failed: int = 0
    findings_count: int = 0


class CrawlListResponse(BaseModel):
    total: int
    limit: int
    offset: int
    crawls: List[CrawlListItem]


class CrawlStatusResponse(BaseModel):
    crawl_id: str
    status: str
    pages_discovered: int = 0
    pages_processed: int = 0
    pages_failed: int = 0
    findings_count: int = 0
    progress: float = Field(..., ge=0.0, le=1.0, description="Estimated completion progress (0.0 to 1.0).")
    next_recommended_action: Literal["wait", "retrieve", "none"]
    # True once no more URLs can be discovered (terminal status, or the
    # workers-drained flag is set). While False, pages_discovered is a
    # running count, NOT a total — render "N discovered so far", never
    # "N of M" against it as a total.
    discovery_complete: bool = False
    # Seconds from started_at to finished_at (terminal) or now (live).
    elapsed_seconds: float = 0.0
    # Inventory accounting (N5): URLs the crawl found but did not process,
    # broken out by exclusion reason, and URLs still waiting. Queued here
    # always means still waiting. Excluded URLs live in their own bucket,
    # never hidden inside queued.
    pages_excluded: int = 0
    excluded_by_reason: Dict[str, int] = Field(default_factory=dict)
    pages_queued: int = 0


# ---------------------------------------------------------------------------
# Lifecycle Control Schemas
# ---------------------------------------------------------------------------

class CrawlControlResponse(BaseModel):
    crawl_id: str
    action: Literal["cancelled", "paused", "resumed", "consolidated", "retried_failed", "deleted"]
    previous_status: str
    current_status: str
    message: str
    details: Dict[str, Any] = Field(default_factory=dict)


# ---------------------------------------------------------------------------
# Audit Findings Schemas
# ---------------------------------------------------------------------------

class AuditFindingResponse(BaseModel):
    id: str
    rule_id: str
    crawl_id: str
    page_id: int
    url: str
    # Canonical page URL, resolved from the page row via page_id; falls back
    # to `url` when the page row is missing. The console reads
    # `page_url ?? url`, so this makes the canonical path real.
    page_url: Optional[str] = None
    category: str
    severity: str
    canvas_zone: str
    explanation: str
    evidence: Dict[str, Any]
    remediation: Optional[Dict[str, Any]] = None
    status: str
    detected_at: Optional[datetime.datetime] = None


class FindingUpdateRequest(BaseModel):
    status: Literal["open", "approved", "rejected", "pending_review"]


class PaginatedFindingsResponse(BaseModel):
    total: int
    page: int
    per_page: int
    total_pages: int
    findings: List[AuditFindingResponse]


# ---------------------------------------------------------------------------
# Page Detail & Summary Schemas
# ---------------------------------------------------------------------------

class PageSummaryItem(BaseModel):
    id: int
    url: str
    canonical_url: str
    status_code: int
    markdown_file_id: Optional[str] = None
    markdown_byte_size: int = 0
    markdown_token_count: int = 0
    finding_counts: Dict[str, int]
    # Total finding count, identical to finding_counts["total"]. The console
    # reads `findings_count ?? finding_counts.total`.
    findings_count: int = 0
    findings_sample: List[Dict[str, Any]] = Field(default_factory=list)


class PaginatedPagesResponse(BaseModel):
    total: int
    page: int
    per_page: int
    total_pages: int
    pages: List[PageSummaryItem]


class PageDetailResponse(BaseModel):
    page: Dict[str, Any]
    findings: List[AuditFindingResponse]


class CrawlSummaryResponse(BaseModel):
    crawl_id: str
    target_url: str
    status: str
    pages_total: int
    pages_with_issues: int
    finding_counts_by_category: Dict[str, int]
    finding_counts_by_severity: Dict[str, int]
    top_findings: List[AuditFindingResponse]
    # Live progress, same corrected source as GET .../status: counts so far
    # (findings_count is the total findings for the crawl to date).
    pages_discovered: int = 0
    pages_processed: int = 0
    pages_failed: int = 0
    findings_count: int = 0
    # False while discovery is still running — pages_discovered is a running
    # count, not a total. True once the total is final.
    discovery_complete: bool = False
    # Seconds from started_at to finished_at (terminal) or now (live).
    elapsed_seconds: float = 0.0
    # Inventory accounting (N5): same source as GET .../status. Excluded
    # URLs by reason, and URLs still waiting.
    pages_excluded: int = 0
    excluded_by_reason: Dict[str, int] = Field(default_factory=dict)
    pages_queued: int = 0


# ---------------------------------------------------------------------------
# Observability: Telemetry, DLQ, Graph & Export Schemas
# ---------------------------------------------------------------------------

class TelemetryReasonCount(BaseModel):
    reason: str
    count: int


class CrawlTelemetryResponse(BaseModel):
    crawl_id: str
    total_dropped: int
    dropped_reasons: List[TelemetryReasonCount]
    recent_events: List[Dict[str, Any]] = Field(default_factory=list)
    # Aliases for the keys the console Operations page reads (Phase 1 P1-2).
    # Canonical names stay total_dropped/dropped_reasons/recent_events; these
    # fields carry the same values under the frontend-expected names.
    total_dropped_links: int = 0
    reason_counts: List[TelemetryReasonCount] = Field(default_factory=list)
    reasons: List[TelemetryReasonCount] = Field(default_factory=list)
    events: List[Dict[str, Any]] = Field(default_factory=list)
    count: int = 0
    total: int = 0


class DLQItem(BaseModel):
    id: int
    url: str
    dlq_reason: str
    failed_at_utc: Optional[datetime.datetime] = None
    task_fields: Dict[str, Any] = Field(default_factory=dict)


class CrawlDLQResponse(BaseModel):
    crawl_id: str
    total_failed_tasks: int
    items: List[DLQItem]
    # Aliases for the keys the console Operations page reads (Phase 1 P1-2).
    count: int = 0
    total: int = 0


class GraphNode(BaseModel):
    id: str
    url: str
    title: Optional[str] = None
    status_code: int = 200
    findings_count: int = 0


class GraphEdge(BaseModel):
    source: str
    target: str
    anchor_text: Optional[str] = None


class CrawlGraphResponse(BaseModel):
    crawl_id: str
    total_nodes: int
    total_edges: int
    nodes: List[GraphNode]
    edges: List[GraphEdge]


class CrawlExportResponse(BaseModel):
    crawl_id: str
    format: Literal["json", "markdown"]
    generated_at: datetime.datetime
    content: str


# ---------------------------------------------------------------------------
# Standardized Error Schema (RFC 7807)
# ---------------------------------------------------------------------------

class ErrorDetail(BaseModel):
    code: str
    message: str
    field: Optional[str] = None


class ErrorResponse(BaseModel):
    type: str = "about:blank"
    title: str
    status: int
    detail: str
    instance: Optional[str] = None
    errors: Optional[List[ErrorDetail]] = None
    timestamp: datetime.datetime = Field(default_factory=lambda: datetime.datetime.now(datetime.UTC))
