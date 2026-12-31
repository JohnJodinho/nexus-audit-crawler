"""
app/api/app.py
==============
FastAPI application factory for the Nexus Audit Query API (Phase 3).
Includes full lifecycle state machine routes, graph visualizer, and RFC 7807 error formatting.
"""

from __future__ import annotations

import asyncio
import logging
import os
from contextlib import AsyncExitStack, asynccontextmanager
from typing import Dict

from fastapi import Depends, FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from sqlalchemy.exc import NoResultFound, SQLAlchemyError
from starlette.exceptions import HTTPException as StarletteHTTPException

from app.api.auth import require_authenticated_principal
from app.api.audit import write_action_audit
from app.api.health_checks import (
    cached_dependency_status,
    dependencies_healthy,
    ensure_core_dependencies,
)
from app.api.maintenance import run_api_retention_cleanup
from app.api.rate_limit import RateLimitMiddleware
from app.api.routes import (
    ask,
    auth,
    client_events,
    control,
    crawls,
    entities,
    events,
    exports,
    findings,
    graph,
    inspection,
    pages,
    retrieval,
    status as status_route,
    summary,
    telemetry,
)
from app.api.schemas import ErrorDetail, ErrorResponse
from app.config import settings
from app.db.engine import close_engine
from app.embed_worker import run_embed_worker_for_crawl
from app.mcp.http import create_mcp_http_app
from app.models.schema import Crawl, init_db
from app.orchestrator import janitor_loop
from app.persistence_worker import run_persistence_worker_for_crawl
from app.redis_client import create_redis_pool
from app.tracing import TraceIdMiddleware, configure_tracing, flush_tracing
from app.db.engine import get_db_session
from sqlalchemy import select

log = logging.getLogger("audit_crawler.api")

# Active persistence consumer tasks registry: crawl_id -> asyncio.Task
_active_persistence_tasks: Dict[str, asyncio.Task] = {}

# Active embedding consumer tasks registry: crawl_id -> asyncio.Task
_active_embed_tasks: Dict[str, asyncio.Task] = {}

# Active PEL janitor tasks registry: crawl_id -> asyncio.Task
_janitor_tasks: Dict[str, asyncio.Task] = {}


def _embedded_worker_enabled() -> bool:
    """Single shared default for RUN_EMBEDDED_WORKER (Phase 1 finding P1-8).

    The lifespan and ``/health`` previously defaulted this flag differently
    ("true" vs "false"), so an unset variable ran the worker while health
    reported it off. Both now read this one default: true.
    """
    return os.getenv("RUN_EMBEDDED_WORKER", "true").lower() in ("true", "1", "yes")


def _is_auditable_mutation(request: Request, principal: object | None) -> bool:
    return bool(
        principal is not None
        and request.method in {"POST", "PUT", "PATCH", "DELETE"}
        and request.url.path.startswith("/api/")
    )


def _audit_resource_ids(request: Request) -> tuple[str | None, str | None]:
    segments = [segment for segment in request.url.path.split("/") if segment]
    crawl_id = segments[2] if len(segments) > 2 and segments[1] == "crawls" else None
    finding_id = None
    if "findings" in segments:
        finding_index = segments.index("findings")
        if finding_index + 1 < len(segments):
            finding_id = segments[finding_index + 1]
    return crawl_id, finding_id


def spawn_persistence_consumer_for_crawl(crawl_id: str) -> None:
    """Register and start a background persistence consumer for a specific crawl_id."""
    existing_task = _active_persistence_tasks.get(crawl_id)
    if existing_task is None or existing_task.done():
        log.info("[PERSIST_MANAGER] Attaching persistence consumer for crawl: %s", crawl_id)
        task = asyncio.create_task(run_persistence_worker_for_crawl(crawl_id, auto_exit_on_drain=True))
        _active_persistence_tasks[crawl_id] = task


def spawn_embed_consumer_for_crawl(crawl_id: str) -> None:
    """Register and start a background embedding consumer for a specific crawl_id."""
    existing_task = _active_embed_tasks.get(crawl_id)
    if existing_task is None or existing_task.done():
        log.info("[EMBED_MANAGER] Attaching embedding consumer for crawl: %s", crawl_id)
        task = asyncio.create_task(run_embed_worker_for_crawl(crawl_id, auto_exit_on_drain=True))
        _active_embed_tasks[crawl_id] = task


async def run_multitenant_embed_manager():
    """
    Background manager dynamically attaching embedding consumers to all active crawl streams.
    Discovers active crawls from Postgres and active Redis embed streams.
    Modelled on ``run_multitenant_persistence_manager``.
    """
    log.info("[EMBED_MANAGER] Starting multi-tenant embedding manager...")
    redis = create_redis_pool()

    try:
        while True:
            try:
                # 1. Discover all non-terminal crawls from Postgres
                async with get_db_session() as session:
                    stmt = select(Crawl).where(Crawl.status.in_(["queued", "running", "paused"]))
                    res = await session.execute(stmt)
                    active_crawls = res.scalars().all()
                    for c in active_crawls:
                        cid = (c.config or {}).get("crawl_id") or str(c.id)
                        spawn_embed_consumer_for_crawl(cid)

                # 2. Also check Redis for any active embed_tasks streams
                async for key in redis.scan_iter("crawl:*:stream:embed_tasks"):
                    key_str = key.decode("utf-8") if isinstance(key, bytes) else str(key)
                    parts = key_str.split(":")
                    if len(parts) >= 4:
                        cid = parts[1]
                        spawn_embed_consumer_for_crawl(cid)

                # 3. Prune finished tasks
                done_cids = [cid for cid, t in _active_embed_tasks.items() if t.done()]
                for cid in done_cids:
                    _active_embed_tasks.pop(cid, None)

            except Exception as loop_err:
                log.debug("[EMBED_MANAGER] Discovery loop error: %s", loop_err)

            await asyncio.sleep(8.0)

    except asyncio.CancelledError:
        log.info("[EMBED_MANAGER] Manager received cancel signal.")
        for task in _active_embed_tasks.values():
            if not task.done():
                task.cancel()
    finally:
        await redis.aclose()


async def run_multitenant_persistence_manager():
    """
    Background manager dynamically attaching persistence consumers to all active crawl streams.
    Discovers active crawls from Postgres and active Redis streams.
    """
    log.info("[PERSIST_MANAGER] Starting multi-tenant persistence manager...")
    redis = create_redis_pool()

    try:
        while True:
            try:
                # 1. Discover all non-terminal crawls from Postgres
                async with get_db_session() as session:
                    stmt = select(Crawl).where(Crawl.status.in_(["queued", "running", "paused"]))
                    res = await session.execute(stmt)
                    active_crawls = res.scalars().all()
                    for c in active_crawls:
                        cid = (c.config or {}).get("crawl_id") or str(c.id)
                        spawn_persistence_consumer_for_crawl(cid)

                # 2. Also check Redis for any active audit_results streams
                async for key in redis.scan_iter("crawl:*:stream:audit_results"):
                    key_str = key.decode("utf-8") if isinstance(key, bytes) else str(key)
                    parts = key_str.split(":")
                    if len(parts) >= 4:
                        cid = parts[1]
                        spawn_persistence_consumer_for_crawl(cid)

                # 3. Prune finished tasks
                done_cids = [cid for cid, t in _active_persistence_tasks.items() if t.done()]
                for cid in done_cids:
                    _active_persistence_tasks.pop(cid, None)

            except Exception as loop_err:
                log.debug("[PERSIST_MANAGER] Discovery loop error: %s", loop_err)

            await asyncio.sleep(8.0)

    except asyncio.CancelledError:
        log.info("[PERSIST_MANAGER] Manager received cancel signal.")
        for task in _active_persistence_tasks.values():
            if not task.done():
                task.cancel()
    finally:
        await redis.aclose()


async def run_multitenant_janitor_manager():
    """
    Background manager attaching a PEL janitor to every active crawl.

    The janitor reclaims Redis stream entries left idle by dead workers
    (PEL timeout) and triggers consolidation once a crawl drains. It was
    previously only reachable via the ``--janitor`` CLI flag, so in the
    deployed API stale PEL entries were never reclaimed (Phase 1 P1-4).
    One janitor task runs per active crawl; finished tasks are pruned and
    re-spawned if the crawl becomes active again.
    """
    log.info("[JANITOR_MANAGER] Starting multi-tenant PEL janitor manager...")
    redis = create_redis_pool()

    # Phase 3 Part B (W-8, FM-05): crawls already reported as stale, so a
    # crawl sitting non-terminal for > 6 h is recorded once, not every
    # 60 s loop iteration.
    _stale_reported: set[str] = set()

    try:
        while True:
            try:
                async with get_db_session() as session:
                    stmt = select(Crawl).where(Crawl.status.in_(["queued", "running", "paused"]))
                    res = await session.execute(stmt)
                    active_crawl_ids: set[str] = set()
                    for c in res.scalars().all():
                        cid = (c.config or {}).get("crawl_id") or str(c.id)
                        active_crawl_ids.add(cid)
                        existing = _janitor_tasks.get(cid)
                        if existing is None or existing.done():
                            log.info("[JANITOR_MANAGER] Attaching PEL janitor for crawl: %s", cid)
                            _janitor_tasks[cid] = asyncio.create_task(janitor_loop(redis, cid))
                        # Stale-crawl early warning: non-terminal for > 6 h.
                        started_at = getattr(c, "started_at", None)
                        if started_at is not None and cid not in _stale_reported:
                            import datetime as _datetime

                            if started_at.tzinfo is None:
                                started_at = started_at.replace(tzinfo=_datetime.timezone.utc)
                            age = _datetime.datetime.now(_datetime.UTC) - started_at
                            if age > _datetime.timedelta(hours=6):
                                _stale_reported.add(cid)
                                from app.observability import emit_event

                                emit_event(
                                    "WARNING", "janitor", "stale_crawl_detected",
                                    f"Crawl {cid} has been non-terminal for over 6 hours.",
                                    details={
                                        "crawl_id": cid,
                                        "status": c.status,
                                        "age_hours": round(age.total_seconds() / 3600, 1),
                                    },
                                )
                    # Forget reports for crawls that are no longer active.
                    _stale_reported.intersection_update(active_crawl_ids)

                done_cids = [cid for cid, t in _janitor_tasks.items() if t.done()]
                for cid in done_cids:
                    _janitor_tasks.pop(cid, None)

            except Exception as loop_err:
                log.debug("[JANITOR_MANAGER] Discovery loop error: %s", loop_err)

            await asyncio.sleep(60.0)

    except asyncio.CancelledError:
        log.info("[JANITOR_MANAGER] Manager received cancel signal.")
        for task in _janitor_tasks.values():
            if not task.done():
                task.cancel()
    finally:
        await redis.aclose()


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Lifespan context manager to initialize DB schema and dispose engine on shutdown."""
    # 0. Tracing first: Langfuse and OpenTelemetry are set up before
    #    any request is served, so every layer and model call lands
    #    in one trace. A failure here never fails startup: tracing
    #    is off and the API works exactly as before.
    configure_tracing()

    # 1. Initialize database tables
    await init_db()

    # 2. Fail startup unless every core dependency is alive. A backend that
    #    boots with a dead Redis/Supabase/Appwrite used to report healthy
    #    while silently dropping work (Phase 1 L1/L10).
    await ensure_core_dependencies()

    # 3. Start multi-tenant persistence manager, embedding manager and PEL janitor
    manager_task: asyncio.Task | None = None
    embed_manager_task: asyncio.Task | None = None
    janitor_task: asyncio.Task | None = None
    retention_task = asyncio.create_task(run_api_retention_cleanup())
    should_run_worker = _embedded_worker_enabled()

    if should_run_worker:
        manager_task = asyncio.create_task(run_multitenant_persistence_manager())
        embed_manager_task = asyncio.create_task(run_multitenant_embed_manager())
        janitor_task = asyncio.create_task(run_multitenant_janitor_manager())

    # The MCP session manager must run for /mcp to serve requests. The
    # mounted streamable HTTP app's own lifespan never runs (only the
    # top-level app's lifespan runs), and without the manager's task
    # group every MCP request fails with "Task group is not
    # initialized". It is entered here, around the serving lifetime,
    # and stops when shutdown begins.
    from app.mcp.http import get_mcp_session_manager

    _mcp_manager = get_mcp_session_manager()
    if _mcp_manager is not None:
        async with _mcp_manager.run():
            yield
    else:
        yield

    # Shutdown sequence
    if manager_task and not manager_task.done():
        manager_task.cancel()
        try:
            await asyncio.wait_for(manager_task, timeout=5.0)
        except (asyncio.CancelledError, asyncio.TimeoutError):
            pass

    if embed_manager_task and not embed_manager_task.done():
        embed_manager_task.cancel()
        try:
            await asyncio.wait_for(embed_manager_task, timeout=5.0)
        except (asyncio.CancelledError, asyncio.TimeoutError):
            pass

    if janitor_task and not janitor_task.done():
        janitor_task.cancel()
        try:
            await asyncio.wait_for(janitor_task, timeout=5.0)
        except (asyncio.CancelledError, asyncio.TimeoutError):
            pass

    if not retention_task.done():
        retention_task.cancel()
        try:
            await asyncio.wait_for(retention_task, timeout=5.0)
        except (asyncio.CancelledError, asyncio.TimeoutError):
            pass

    for task in _active_persistence_tasks.values():
        if not task.done():
            task.cancel()

    for task in _active_embed_tasks.values():
        if not task.done():
            task.cancel()

    for task in _janitor_tasks.values():
        if not task.done():
            task.cancel()

    await close_engine()

    # Flush buffered spans to Langfuse before the process exits.
    flush_tracing()



def create_app() -> FastAPI:
    """Create and configure the FastAPI application instance."""
    app = FastAPI(
        title="Nexus Audit Query API",
        description="Deterministic REST API powering AuditMorph Studio and MCP Adapters with complete lifecycle management.",
        version="1.0.0",
        lifespan=lifespan,
    )
    app.state.audit_action_writer = write_action_audit

    # The SSE endpoints return a live text/event-stream, but FastAPI's
    # generated schema merges the default application/json 200 response
    # with the route's ``responses`` override (Phase 1 finding P1-1).
    # Force the contract to the real media type for those paths.
    _sse_paths = (
        "/api/events",
        "/api/crawls/{crawl_id}/events",
        "/api/crawls/{crawl_id}/events/stream",
        "/api/crawls/{crawl_id}/exports/previews/{preview_id}/events",
    )
    _default_openapi = app.openapi

    def _custom_openapi():
        schema = _default_openapi()
        for sse_path in _sse_paths:
            operations = schema.get("paths", {}).get(sse_path, {})
            for operation in operations.values():
                if not isinstance(operation, dict):
                    continue
                operation["responses"] = {
                    "200": {
                        "description": "Server-sent events stream.",
                        "content": {
                            "text/event-stream": {"schema": {"type": "string"}}
                        },
                    }
                }
        return schema

    app.openapi = _custom_openapi

    # Global per-IP rate limit for /api routes (login keeps its own limiter).
    app.add_middleware(RateLimitMiddleware)

    # One trace id per request, on every response. Added last so it
    # runs first, before the rate limiter and the routes, and the
    # trace id is set for the whole request.
    app.add_middleware(TraceIdMiddleware)

    # Browser access is limited to the configured console origins.
    app.add_middleware(
        CORSMiddleware,
        allow_origins=settings.api_cors_origins,
        allow_credentials=False,
        allow_methods=["GET", "POST", "PATCH", "DELETE", "OPTIONS"],
        allow_headers=["Authorization", "Content-Type", "Last-Event-ID"],
    )

    def _error_body(request: Request, *, title: str, status_code: int, detail: str, code: str | None = None) -> JSONResponse:
        """Render an RFC 7807 ErrorResponse. ``detail`` is kept so existing
        clients that read ``detail`` keep working."""
        errors = (
            [ErrorDetail(code=code, message=detail)] if code else None
        )
        body = ErrorResponse(
            title=title,
            status=status_code,
            detail=detail,
            instance=request.url.path,
            errors=errors,
        )
        return JSONResponse(status_code=status_code, content=body.model_dump(mode="json"))

    @app.exception_handler(StarletteHTTPException)
    async def _http_exception_handler(request: Request, exc: StarletteHTTPException):
        detail = exc.detail
        if isinstance(detail, dict):
            # Preserve the structured detail verbatim: existing clients and
            # tests read ``detail.code`` / ``detail.message`` for 422s, and
            # the RFC 7807 envelope (type/title/status/errors) carries the
            # same code alongside it.
            code = str(detail.get("code")) if detail.get("code") else None
            message = str(detail.get("message") or detail)
            errors = (
                [ErrorDetail(code=code, message=message)] if code else None
            )
            body = ErrorResponse(
                title=f"HTTP {exc.status_code}",
                status=exc.status_code,
                detail=message,
                instance=request.url.path,
                errors=errors,
            )
            content = body.model_dump(mode="json")
            content["detail"] = detail
            return JSONResponse(status_code=exc.status_code, content=content)
        return _error_body(
            request,
            title=f"HTTP {exc.status_code}",
            status_code=exc.status_code,
            detail=str(detail),
        )

    @app.exception_handler(RequestValidationError)
    async def _validation_exception_handler(request: Request, exc: RequestValidationError):
        errors = [
            ErrorDetail(
                code="VALIDATION_ERROR",
                message=f"{'.'.join(str(part) for part in err.get('loc', []))}: {err.get('msg')}",
                field=".".join(str(part) for part in err.get("loc", []) if part != "body") or None,
            )
            for err in exc.errors()
        ]
        body = ErrorResponse(
            title="Validation failed",
            status=422,
            detail="Request validation failed.",
            instance=request.url.path,
            errors=errors,
        )
        return JSONResponse(status_code=422, content=body.model_dump(mode="json"))

    @app.exception_handler(NoResultFound)
    async def _no_result_handler(request: Request, exc: NoResultFound):
        return _error_body(
            request,
            title="Not Found",
            status_code=404,
            detail="The requested resource was not found.",
            code="NOT_FOUND",
        )

    @app.exception_handler(Exception)
    async def _unhandled_exception_handler(request: Request, exc: Exception):
        log.exception("Unhandled exception for %s %s", request.method, request.url.path)
        return _error_body(
            request,
            title="Internal Server Error",
            status_code=500,
            detail="An unexpected error occurred.",
            code="INTERNAL_ERROR",
        )

    # Every crawl-data and action route shares the same API-side authorization.
    protected_router_options = {
        "prefix": "/api/crawls",
        "dependencies": [Depends(require_authenticated_principal)],
    }
    app.include_router(crawls.router, tags=["Crawls"], **protected_router_options)
    app.include_router(status_route.router, tags=["Status"], **protected_router_options)
    app.include_router(control.router, tags=["Lifecycle Control"], **protected_router_options)
    app.include_router(telemetry.router, tags=["Telemetry & DLQ"], **protected_router_options)
    app.include_router(graph.router, tags=["Graph & Export"], **protected_router_options)
    if settings.ENABLE_EXPORT_FEATURES:
        app.include_router(exports.router, tags=["Content Exports"], **protected_router_options)
    app.include_router(findings.router, tags=["Findings"], **protected_router_options)
    app.include_router(pages.router, tags=["Pages"], **protected_router_options)
    app.include_router(inspection.router, tags=["Inspection"], **protected_router_options)
    app.include_router(retrieval.router, tags=["Retrieval"], **protected_router_options)
    app.include_router(ask.router, tags=["Ask"], **protected_router_options)
    app.include_router(entities.router, tags=["Entities"], **protected_router_options)
    app.include_router(
        inspection.url_rules_router,
        prefix="/api",
        tags=["URL Rules"],
        dependencies=[Depends(require_authenticated_principal)],
    )
    app.include_router(summary.router, tags=["Summary"], **protected_router_options)
    app.include_router(
        events.router,
        prefix="/api",
        tags=["Events"],
        dependencies=[Depends(require_authenticated_principal)],
    )
    # Phase 3 Part B (B.5): console telemetry intake (auth'd, 202).
    app.include_router(
        client_events.router,
        tags=["Telemetry"],
        dependencies=[Depends(require_authenticated_principal)],
    )
    app.include_router(auth.router)

    async def write_request_audit(request: Request, response_status: int) -> None:
        principal = getattr(request.state, "principal", None)
        if not _is_auditable_mutation(request, principal):
            return

        crawl_id, finding_id = _audit_resource_ids(request)
        try:
            await request.app.state.audit_action_writer(
                principal,
                f"{request.method} {request.url.path}",
                crawl_id,
                finding_id,
                response_status,
            )
        except (SQLAlchemyError, OSError, ValueError) as exc:
            log.error(
                "Could not persist API action audit (%s) for %s.",
                type(exc).__name__,
                request.method,
            )

    @app.middleware("http")
    async def audit_mutating_requests(request: Request, call_next):
        try:
            response = await call_next(request)
        except Exception:
            await write_request_audit(request, 500)
            raise

        await write_request_audit(request, response.status_code)
        return response

    async def _dependency_status(request: Request) -> dict[str, dict[str, str]]:
        """Dependency status, via an app.state override when tests set one."""
        checker = getattr(request.app.state, "dependency_checker", None)
        if checker is not None:
            return await checker()
        return await cached_dependency_status()

    @app.get("/", tags=["Health"])
    @app.get("/health", tags=["Health"])
    async def health_check(request: Request):
        """Liveness + per-dependency status.

        Always HTTP 200 (this is the liveness signal): ``status`` is
        ``healthy`` only when every core dependency is up, otherwise
        ``degraded`` with per-dependency detail. Use ``/ready`` for a
        readiness gate that fails closed.
        """
        dependencies = await _dependency_status(request)
        healthy = dependencies_healthy(dependencies)
        return {
            "status": "healthy" if healthy else "degraded",
            "service": "nexus-audit-crawler-api",
            "version": "1.0.0",
            "embedded_worker": _embedded_worker_enabled(),
            "dependencies": dependencies,
        }

    @app.get("/ready", tags=["Health"])
    async def readiness_check(request: Request):
        """Readiness gate: 200 only when every core dependency is up."""
        dependencies = await _dependency_status(request)
        if not dependencies_healthy(dependencies):
            return JSONResponse(
                status_code=503,
                content={
                    "status": "not_ready",
                    "service": "nexus-audit-crawler-api",
                    "dependencies": dependencies,
                },
            )
        return {
            "status": "ready",
            "service": "nexus-audit-crawler-api",
            "dependencies": dependencies,
        }

    # Stage 3: MCP server at /mcp (streamable HTTP), authenticated with
    # the operator JWT and its scope. The mount is skipped when the MCP
    # SDK is not installed, so startup never fails on a missing extra.
    # The streamable HTTP app serves its endpoint at /mcp itself, so it
    # is mounted at the root and placed last, after every other route:
    # /api/*, /health, / and /ready match first, and only /mcp (and
    # unknown paths, which 404 inside the MCP app) reach it. Mounting
    # it under /mcp would put the endpoint at /mcp/mcp.
    mcp_http_app = create_mcp_http_app()
    if mcp_http_app is not None:
        app.mount("/", mcp_http_app)

    return app


app = create_app()
