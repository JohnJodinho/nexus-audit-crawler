"""
tests/test_phase2_fixes.py
==========================
Regression tests for the Phase 2 backend fixes (see PHASE2_BACKEND_NOTES.md).

Covers: route ordering (P2-5), 404-vs-500 (P1-3), duplicate create 200
(P2-1), health gating (L1/P1-8), SSE progress emission (P2-11), Appwrite
failure handling (P0-1/P0-2), delete purge refcount (P0-3), telemetry/DLQ
aliases (P1-2), contacts/search totals (P2-2/P2-3), consolidate spelling
(P1-6), Redis URL redaction (N1), orchestrator --url/--depth (P2-4),
migration 2 (html_file_id), SSE OpenAPI contract (P1-1), global rate
limiting (P2-9).
"""

from __future__ import annotations

import asyncio
import datetime
import json
import uuid
from types import SimpleNamespace
from typing import AsyncGenerator
from unittest.mock import AsyncMock, MagicMock, patch

import fakeredis.aioredis
import pytest
import pytest_asyncio
from fastapi import Request
from httpx import ASGITransport, AsyncClient
from sqlalchemy import select

from app.api.app import create_app
from app.api.auth import Principal, require_authenticated_principal
from app.api.deps import get_db, get_redis, resolve_crawl_uuid
from app.api.finding_response import fetch_page_urls, finding_response
from app.api.routes.control import cancel_crawl, pause_crawl, resume_crawl
from app.consolidation import consolidate_crawl
from app.models.schema import AuditFinding, Crawl, Page, PageContact
from app.orchestrator import _run_crawl_consolidation


# ---------------------------------------------------------------------------
# Shared fixtures (same shape as tests/test_api.py)
# ---------------------------------------------------------------------------


@pytest_asyncio.fixture
async def test_redis():
    client = fakeredis.aioredis.FakeRedis(decode_responses=True)
    yield client
    await client.aclose()


@pytest_asyncio.fixture
async def mock_db_session() -> AsyncMock:
    session = AsyncMock()
    session.add = MagicMock()
    session.commit = AsyncMock()
    session.flush = AsyncMock()
    return session


@pytest_asyncio.fixture
async def client(mock_db_session: AsyncMock, test_redis) -> AsyncGenerator[AsyncClient, None]:
    app = create_app()

    async def override_get_db():
        yield mock_db_session

    async def override_get_redis():
        yield test_redis

    async def override_auth(request: Request):
        principal = Principal(subject="test-operator", actor_type="operator")
        request.state.principal = principal
        return principal

    async def override_audit(*_args):
        return None

    async def override_dependency_checker():
        return {
            "redis": {"status": "ok", "detail": "redis://localhost:6379"},
            "postgres": {"status": "ok", "detail": "SELECT 1 succeeded"},
            "appwrite": {"status": "ok", "detail": "bucket reachable"},
        }

    app.dependency_overrides[get_db] = override_get_db
    app.dependency_overrides[get_redis] = override_get_redis
    app.dependency_overrides[require_authenticated_principal] = override_auth
    app.state.audit_action_writer = override_audit
    app.state.dependency_checker = override_dependency_checker

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac


def _none_result():
    res = MagicMock()
    res.scalar_one_or_none.return_value = None
    res.scalar_one.return_value = 0
    res.scalars.return_value.all.return_value = []
    return res


def _crawl_exists_result(crawl_uuid):
    res = MagicMock()
    res.scalar_one_or_none.return_value = crawl_uuid
    return res


# ---------------------------------------------------------------------------
# P2-5: export route ordering — previews win, "previews" is never an export id
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_preview_route_wins_over_export_id(client: AsyncClient, mock_db_session: AsyncMock):
    """GET /exports/previews/<id> must hit the preview handler even though
    /exports/{export_id} also matches that shape."""
    preview_id = "preview-abc123"
    job = SimpleNamespace(
        id=preview_id, crawl_id=uuid.uuid4(), status="completed",
        result={}, error_code=None, error_message=None,
    )
    res = MagicMock()
    res.scalar_one_or_none.return_value = job
    mock_db_session.execute.return_value = res

    resp = await client.get(f"/api/crawls/some-crawl/exports/previews/{preview_id}")
    assert resp.status_code == 200
    assert resp.json()["job_id"] == preview_id


@pytest.mark.asyncio
async def test_previews_literal_is_not_an_export_id(client: AsyncClient, mock_db_session: AsyncMock):
    mock_db_session.execute.return_value = _none_result()
    resp = await client.get("/api/crawls/some-crawl/exports/previews")
    assert resp.status_code == 404


# ---------------------------------------------------------------------------
# P1-3: unknown crawl/page returns 404, never 500
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("path", [
    "/api/crawls/11111111-2222-3333-4444-555555555555/paths",
    "/api/crawls/11111111-2222-3333-4444-555555555555/contacts",
    "/api/crawls/11111111-2222-3333-4444-555555555555/search?q=test",
    "/api/crawls/11111111-2222-3333-4444-555555555555/pages",
    "/api/crawls/11111111-2222-3333-4444-555555555555/findings",
    "/api/crawls/11111111-2222-3333-4444-555555555555/pages/1/metadata",
    "/api/crawls/11111111-2222-3333-4444-555555555555/pages/1/links",
    "/api/crawls/11111111-2222-3333-4444-555555555555/failures",
    "/api/crawls/11111111-2222-3333-4444-555555555555/statistics",
    "/api/crawls/11111111-2222-3333-4444-555555555555/artifacts",
])
async def test_unknown_crawl_returns_404(client: AsyncClient, mock_db_session: AsyncMock, path: str):
    mock_db_session.execute.return_value = _none_result()
    resp = await client.get(path)
    assert resp.status_code == 404, (path, resp.text)
    body = resp.json()
    assert body["status"] == 404
    assert body["title"] in ("Not Found", "HTTP 404")


# ---------------------------------------------------------------------------
# P2-1: duplicate create via the Redis seed lock returns 200
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_duplicate_create_via_seed_lock_returns_200(
    client: AsyncClient, mock_db_session: AsyncMock, test_redis
):
    """Second create while the seed lock is held returns 200 + is_duplicate."""
    mock_res = MagicMock()
    mock_res.scalars.return_value.first.return_value = None
    mock_db_session.execute.return_value = mock_res
    # Pre-hold the seed lock so creation takes the lock branch.
    from app.utils.utilities import canonicalize_url, get_fingerprint

    canonical = canonicalize_url("https://audit-target.com/")
    lock_key = f"lock:crawl:seed:{get_fingerprint(canonical)}"
    await test_redis.set(lock_key, "crawl-locked-1", ex=300)

    resp = await client.post(
        "/api/crawls",
        json={"url": "https://audit-target.com/", "config": {"worker_count": 2}},
    )
    assert resp.status_code == 200
    assert resp.json()["is_duplicate"] is True


# ---------------------------------------------------------------------------
# P1-2: telemetry / DLQ aliases
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_telemetry_aliases_present(client: AsyncClient, mock_db_session: AsyncMock):
    crawl_uuid = uuid.uuid4()
    mock_crawl = _crawl_exists_result(crawl_uuid)
    mock_count = MagicMock()
    mock_count.scalar_one.return_value = 3
    mock_reasons = MagicMock()
    mock_reasons.all.return_value = [("DENY_LIST", 3)]
    mock_events = MagicMock()
    mock_events.scalars.return_value.all.return_value = []
    mock_db_session.execute.side_effect = [mock_crawl, mock_count, mock_reasons, mock_events]

    resp = await client.get(f"/api/crawls/{crawl_uuid}/telemetry")
    assert resp.status_code == 200
    data = resp.json()
    assert data["total_dropped"] == 3
    assert data["total_dropped_links"] == 3
    assert data["count"] == 3
    assert data["total"] == 3
    assert data["reason_counts"] == [{"reason": "DENY_LIST", "count": 3}]
    assert data["reasons"] == [{"reason": "DENY_LIST", "count": 3}]


@pytest.mark.asyncio
async def test_dlq_aliases_present(client: AsyncClient, mock_db_session: AsyncMock):
    crawl_uuid = uuid.uuid4()
    mock_crawl = _crawl_exists_result(crawl_uuid)
    mock_count = MagicMock()
    mock_count.scalar_one.return_value = 2
    mock_items = MagicMock()
    mock_items.scalars.return_value.all.return_value = []
    mock_db_session.execute.side_effect = [mock_crawl, mock_count, mock_items]

    resp = await client.get(f"/api/crawls/{crawl_uuid}/dlq")
    assert resp.status_code == 200
    data = resp.json()
    assert data["total_failed_tasks"] == 2
    assert data["count"] == 2
    assert data["total"] == 2


# ---------------------------------------------------------------------------
# P2-2 / P2-3: contacts + search totals are DB totals, not page sizes
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_contacts_total_is_db_total(client: AsyncClient, mock_db_session: AsyncMock):
    crawl_uuid = uuid.uuid4()
    mock_crawl = _crawl_exists_result(crawl_uuid)
    mock_count = MagicMock()
    mock_count.scalar_one.return_value = 5
    row1 = PageContact(page_id=1, kind="email", value="a@example.com")
    row2 = PageContact(page_id=2, kind="email", value="a@example.com")
    mock_rows = MagicMock()
    mock_rows.scalars.return_value.all.return_value = [row1, row2]
    mock_db_session.execute.side_effect = [mock_crawl, mock_count, mock_rows]

    resp = await client.get(f"/api/crawls/{crawl_uuid}/contacts")
    assert resp.status_code == 200
    data = resp.json()
    assert data["total"] == 5  # DB total, not len(page) == 1 grouped entry
    assert len(data["contacts"]) == 1
    assert data["contacts"][0]["source_pages"] == [{"page_id": 1}, {"page_id": 2}]
    assert len(data["emails"]) == 1
    assert data["phones"] == []


@pytest.mark.asyncio
async def test_search_total_is_full_match_count(client: AsyncClient, mock_db_session: AsyncMock):
    crawl_uuid = uuid.uuid4()
    mock_crawl = _crawl_exists_result(crawl_uuid)
    mock_count = MagicMock()
    mock_count.scalar_one.return_value = 7
    page = Page(
        id=1, crawl_id=crawl_uuid, url="https://example.com",
        canonical_url="https://example.com", summary="hello",
        metadata_={},
    )
    mock_rows = MagicMock()
    # Phase 1: the rows query returns (page, rank, headline, is_fts, is_url)
    # tuples via .all(), not Page objects via .scalars().all().
    mock_rows.all.return_value = [(page, 0.5, "hello", True, False)]
    mock_db_session.execute.side_effect = [mock_crawl, mock_count, mock_rows]

    resp = await client.get(f"/api/crawls/{crawl_uuid}/search?q=example&limit=1")
    assert resp.status_code == 200
    data = resp.json()
    assert data["total"] == 7  # full match count, not len(page) == 1
    assert len(data["results"]) == 1


# ---------------------------------------------------------------------------
# P1-6: consolidate returns "finished"
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_consolidate_returns_finished_status(
    client: AsyncClient, mock_db_session: AsyncMock, monkeypatch, test_redis
):
    crawl_uuid = uuid.uuid4()
    crawl = Crawl(
        id=crawl_uuid, target_url="https://example.com",
        target_domain="example.com", status="running",
    )
    res = MagicMock()
    res.scalar_one_or_none.return_value = crawl
    mock_db_session.execute.return_value = res
    monkeypatch.setattr(
        "app.api.routes.control.consolidate_crawl",
        AsyncMock(return_value={"pages_processed": 2}),
    )
    # N4: manual consolidate is gated on the shared drain gate — arrange
    # a fully drained crawl (workers_done set, consumer groups empty) so
    # the endpoint proceeds instead of returning 409.
    from app.redis_client import (
        consumer_group_name,
        dlq_key,
        persist_consumer_group_name,
        results_key,
        tasks_key,
        telemetry_key,
    )

    crawl_id = str(crawl_uuid)
    await test_redis.xgroup_create(
        tasks_key(crawl_id), consumer_group_name(crawl_id), id="0", mkstream=True
    )
    for stream in (
        results_key(crawl_id),
        telemetry_key(crawl_id),
        dlq_key(crawl_id),
    ):
        await test_redis.xgroup_create(
            stream, persist_consumer_group_name(crawl_id), id="0", mkstream=True
        )
    await test_redis.set(f"crawl:{crawl_id}:control:workers_done", "1")

    resp = await client.post(f"/api/crawls/{crawl_uuid}/consolidate")
    assert resp.status_code == 200
    assert resp.json()["current_status"] == "finished"


# ---------------------------------------------------------------------------
# L1/P1-8: health gating — dependency down at startup must raise
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_startup_gate_raises_when_dependency_down():
    from app.api.health_checks import ensure_core_dependencies

    def failing_redis_factory():
        raise ConnectionError("redis down")

    class FailingSessionFactory:
        def __call__(self):
            raise ConnectionError("postgres down")

    class UnconfiguredAppwrite:
        is_configured = False

    with pytest.raises(RuntimeError, match="Core dependencies unavailable"):
        await ensure_core_dependencies(
            redis_factory=failing_redis_factory,
            session_factory=FailingSessionFactory(),
            appwrite=UnconfiguredAppwrite(),
        )


@pytest.mark.asyncio
async def test_startup_gate_passes_when_all_dependencies_ok():
    from app.api.health_checks import check_dependencies, dependencies_healthy

    class FakeRedis:
        async def ping(self):
            return True

        async def aclose(self):
            return None

    class FakeSession:
        async def execute(self, *args, **kwargs):
            return MagicMock()

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

    class FakeSessionFactory:
        def __call__(self):
            return FakeSession()

    class FakeAppwrite:
        is_configured = True

        async def ping(self):
            return None

    results = await check_dependencies(
        redis_factory=FakeRedis,
        session_factory=FakeSessionFactory(),
        appwrite=FakeAppwrite(),
    )
    assert dependencies_healthy(results)
    assert set(results) == {"redis", "postgres", "appwrite"}


# ---------------------------------------------------------------------------
# N1: Redis URL redaction
# ---------------------------------------------------------------------------


def test_redacted_redis_url_hides_password():
    from app.redis_client import redacted_redis_url

    redacted = redacted_redis_url("rediss://:s3cret-password@intimate-stag-132412.upstash.io:6379/0")
    assert "s3cret-password" not in redacted
    assert redacted == "rediss://intimate-stag-132412.upstash.io:6379"
    assert redacted_redis_url("redis://localhost:6379/0") == "redis://localhost:6379"


# ---------------------------------------------------------------------------
# P1-1: SSE endpoints advertise text/event-stream in OpenAPI
# ---------------------------------------------------------------------------


def test_sse_openapi_contract_is_event_stream():
    app = create_app()
    paths = app.openapi()["paths"]
    for path in (
        "/api/events",
        "/api/crawls/{crawl_id}/events",
        "/api/crawls/{crawl_id}/events/stream",
        "/api/crawls/{crawl_id}/exports/previews/{preview_id}/events",
    ):
        assert path in paths, path
        content = paths[path]["get"]["responses"]["200"]["content"]
        assert "text/event-stream" in content, path
        assert "application/json" not in content, path


def test_ready_endpoint_exists_in_openapi():
    app = create_app()
    assert "/ready" in app.openapi()["paths"]


# ---------------------------------------------------------------------------
# P0-1: Appwrite upload failure must raise, never persist a success
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_persist_raises_when_markdown_upload_fails(monkeypatch):
    from app.persistence_worker import process_result_message
    from app.storage.appwrite_client import storage_client

    session = AsyncMock()
    session.add = MagicMock()
    session.commit = AsyncMock()
    session.flush = AsyncMock()
    crawl_lookup = MagicMock()
    crawl_lookup.scalar_one_or_none.return_value = None
    session.execute.return_value = crawl_lookup

    monkeypatch.setattr(
        storage_client, "upload_markdown",
        AsyncMock(side_effect=RuntimeError("Appwrite down")),
    )
    payload = {"url": "https://example.com/", "raw_markdown": "# hi", "domain": "example.com"}
    with pytest.raises(RuntimeError, match="Appwrite down"):
        await process_result_message(session, "crawl-1", "1-0", payload)
    # Only the crawl-lookup query ran; no page insert happened.
    assert session.execute.await_count == 1


@pytest.mark.asyncio
async def test_persist_raises_when_markdown_upload_returns_empty(monkeypatch):
    from app.persistence_worker import process_result_message
    from app.storage.appwrite_client import storage_client

    session = AsyncMock()
    session.add = MagicMock()
    session.commit = AsyncMock()
    session.flush = AsyncMock()
    crawl_lookup = MagicMock()
    crawl_lookup.scalar_one_or_none.return_value = None
    session.execute.return_value = crawl_lookup

    monkeypatch.setattr(storage_client, "upload_markdown", AsyncMock(return_value=""))
    payload = {"url": "https://example.com/", "raw_markdown": "# hi", "domain": "example.com"}
    with pytest.raises(RuntimeError, match="no file ID"):
        await process_result_message(session, "crawl-1", "1-0", payload)


@pytest.mark.asyncio
async def test_export_finish_raises_without_archive(monkeypatch):
    from app.api.routes.exports import _finish_export
    from app.models.schema import ExportJob
    from app.storage.appwrite_client import storage_client

    monkeypatch.setattr(storage_client, "upload_bytes", AsyncMock(return_value=""))
    job = ExportJob(id="export-abc123", crawl_id=uuid.uuid4(), request={})
    with pytest.raises(RuntimeError, match="no file ID"):
        await _finish_export(job, b"zip-bytes", {"unavailable_content": []})
    assert job.archive_file_id is None
    assert job.status != "completed"


# ---------------------------------------------------------------------------
# P2-11: crawl.progress + finding.available are emitted on page persist
# ---------------------------------------------------------------------------


class _FakeResult:
    def __init__(self, scalar=None):
        self._scalar = scalar

    def scalar_one_or_none(self):
        return self._scalar

    def scalar_one(self):
        return self._scalar


@pytest.mark.asyncio
async def test_page_persist_emits_progress_and_finding_events():
    from app.persistence_support import persist_stream_message

    session = AsyncMock()
    published: list[dict] = []

    class FakeRedis:
        async def publish(self, channel, message):
            published.append({"channel": channel, "message": json.loads(message)})

        async def xack(self, *args):
            return None

    crawl_obj = SimpleNamespace(
        pages_processed=3, pages_discovered=5, pages_failed=0,
        config={"max_pages": 10},
    )
    session.execute.side_effect = [
        _FakeResult("msg-1"),        # claim_stream_message
        _FakeResult(crawl_obj),      # crawl lookup for progress metrics
        _FakeResult(10),             # page.available insert
        _FakeResult(None),           # pg_notify (page.available)
        _FakeResult(11),             # crawl.progress insert
        _FakeResult(None),           # pg_notify (progress)
        _FakeResult(12),             # finding.available insert
        _FakeResult(None),           # pg_notify (finding)
    ]

    async def fake_result_processor(session, crawl_id, message_id, payload):
        return ["1:seo.missing_h1"]

    redis = FakeRedis()
    await persist_stream_message(
        session, "crawl-1", "crawl:crawl-1:stream:audit_results", "1-0",
        {"url": "https://example.com/"},
        "crawl:crawl-1:stream:audit_results",
        "crawl:crawl-1:stream:dropped_telemetry",
        "crawl:crawl-1:stream:dlq",
        fake_result_processor,
        AsyncMock(), AsyncMock(),
        redis=redis,
    )
    event_types = [msg["message"]["event_type"] for msg in published]
    assert "page.available" in event_types
    assert "crawl.progress" in event_types
    assert "finding.available" in event_types
    # The Redis wakeup message carries only ids; the full payload lives in
    # the persisted event row (the SSE stream re-reads it from Postgres).
    # Assert the payloads from the INSERT statements the handler executed.
    inserted: dict[str, dict] = {}
    for call in session.execute.call_args_list:
        statement = call.args[0]
        try:
            params = statement.compile().params
        except Exception:
            continue
        if isinstance(params, dict) and params.get("event_type"):
            inserted[params["event_type"]] = params.get("payload") or {}
    assert inserted["crawl.progress"]["pages_processed"] == 3
    assert inserted["crawl.progress"]["progress"] == 0.3
    assert inserted["finding.available"]["finding_id"] == "1:seo.missing_h1"


# ---------------------------------------------------------------------------
# P0-3: delete purge refcount — shared blob kept, exclusive blob deleted
# ---------------------------------------------------------------------------


class _RowResult:
    def __init__(self, scalar=None, rows=None):
        self._scalar = scalar
        self._rows = rows or []

    def scalar_one_or_none(self):
        return self._scalar

    def scalar_one(self):
        return self._scalar

    def scalars(self):
        return SimpleNamespace(all=lambda: self._rows)


@pytest.mark.asyncio
async def test_delete_purge_refcount(client: AsyncClient, mock_db_session: AsyncMock, monkeypatch):
    from app.api.routes import crawls as crawls_module

    crawl_uuid = uuid.uuid4()
    crawl = Crawl(
        id=crawl_uuid, target_url="https://example.com",
        target_domain="example.com", status="finished",
    )
    shared_page = Page(
        id=1, crawl_id=crawl_uuid, url="https://example.com/",
        canonical_url="https://example.com", markdown_file_id="md_shared",
        html_file_id=None, screenshot_file_id=None,
        xhr_payloads=None, hydration_state=None, metadata_={},
    )
    exclusive_page = Page(
        id=2, crawl_id=crawl_uuid, url="https://example.com/about",
        canonical_url="https://example.com/about", markdown_file_id="md_only",
        html_file_id=None, screenshot_file_id=None,
        xhr_payloads=None, hydration_state=None, metadata_={},
    )
    deleted: list[str] = []

    async def fake_delete_file(file_id: str):
        deleted.append(file_id)

    monkeypatch.setattr(
        crawls_module.storage_client, "delete_file", fake_delete_file
    )

    def fake_execute(statement, *args, **kwargs):
        sql = str(statement)
        params = {}
        try:
            params = statement.compile().params
        except Exception:
            params = {}
        values = list(params.values())
        if "FROM crawls" in sql:
            return _RowResult(scalar=crawl)
        if "FROM pages" in sql and "count(" not in sql:
            return _RowResult(rows=[shared_page, exclusive_page])
        if "FROM export_jobs" in sql and "count(" not in sql:
            return _RowResult(rows=[])
        if "INSERT INTO crawl_api_events" in sql:
            return _RowResult(scalar=99)
        if "pg_notify" in sql:
            return _RowResult(scalar=None)
        if "count(" in sql:
            # Refcount: md_shared survives (referenced by another crawl).
            if "md_shared" in values:
                return _RowResult(scalar=1)
            return _RowResult(scalar=0)
        return _RowResult(scalar=None)

    async def fake_execute_async(statement, *args, **kwargs):
        return fake_execute(statement, *args, **kwargs)

    mock_db_session.execute.side_effect = fake_execute_async

    resp = await client.delete(f"/api/crawls/{crawl_uuid}")
    assert resp.status_code == 200, resp.text
    data = resp.json()
    assert data["details"]["blobs_purged"] == 1
    assert data["details"]["blobs_retained_shared"] == 1
    assert deleted == ["md_only"]


# ---------------------------------------------------------------------------
# P2-4: orchestrator accepts the workflow's --url/--depth flags
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_orchestrator_url_depth_flags(monkeypatch):
    import app.orchestrator as orch

    monkeypatch.setattr("sys.argv", [
        "orchestrator", "--url", "https://example.com/page",
        "--crawl-id", "crawl-manual-1", "--depth", "2",
    ])
    fake_redis = AsyncMock()
    monkeypatch.setattr(orch, "create_redis_pool", lambda *a, **k: fake_redis)
    monkeypatch.setattr(orch, "ensure_consumer_group", AsyncMock())
    publish = AsyncMock(return_value="1-0")
    monkeypatch.setattr(orch, "publish_seed_url", publish)

    await orch._cli_main()

    _, kwargs = publish.await_args_list[0] if hasattr(publish, "await_args_list") else (None, None)
    args, kwargs = publish.call_args
    # publish_seed_url(redis, url, domain, crawl_id, depth=...)
    assert args[1] == "https://example.com/page"
    assert args[2] == "example.com"  # domain derived from the URL
    assert args[3] == "crawl-manual-1"
    assert kwargs.get("depth") == 2


# ---------------------------------------------------------------------------
# Migration 2: pages.html_file_id
# ---------------------------------------------------------------------------


def test_migration_2_adds_html_file_id_column(monkeypatch):
    from app.db import migrations

    calls: list[str] = []

    class FakeInspector:
        def get_columns(self, table):
            return [{"name": "id"}, {"name": "markdown_file_id"}]

    monkeypatch.setattr("sqlalchemy.inspect", lambda conn: FakeInspector())
    connection = MagicMock()
    connection.execute.side_effect = lambda stmt, *a, **k: calls.append(str(stmt))

    migrations._add_page_html_file_id(connection)

    assert any("ADD COLUMN html_file_id" in call for call in calls)
    assert any("metadata ->> 'html_file_id'" in call for call in calls)
    migration_names = {version: name for version, name, _ in migrations._MIGRATIONS}
    assert migration_names[2] == "add_page_html_file_id"


# ---------------------------------------------------------------------------
# P2-9: global rate limit returns 429 with Retry-After
# ---------------------------------------------------------------------------


class _StubRedis:
    """Minimal Redis stand-in implementing the Lua counter semantics."""

    def __init__(self):
        self._counts: dict[str, int] = {}

    async def eval(self, script, numkeys, key, window):
        self._counts[key] = self._counts.get(key, 0) + 1
        return self._counts[key]

    async def ttl(self, key):
        return 42

    async def aclose(self):
        return None


@pytest.mark.asyncio
async def test_global_rate_limit_returns_429_with_retry_after(monkeypatch):
    from starlette.applications import Starlette
    from starlette.responses import JSONResponse
    from starlette.routing import Route

    from app.api.rate_limit import RateLimitMiddleware

    async def hello(request):
        return JSONResponse({"ok": True})

    app = Starlette(routes=[Route("/api/crawls", hello)])
    middleware = RateLimitMiddleware(app, limit=2, window_seconds=60)
    monkeypatch.setattr(middleware, "_redis", _StubRedis())
    transport = ASGITransport(app=middleware)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        assert (await ac.get("/api/crawls")).status_code == 200
        assert (await ac.get("/api/crawls")).status_code == 200
        limited = await ac.get("/api/crawls")
        assert limited.status_code == 429
        assert limited.headers["Retry-After"] == "42"


@pytest.mark.asyncio
async def test_global_rate_limit_fails_open_when_redis_down(monkeypatch):
    from starlette.applications import Starlette
    from starlette.responses import JSONResponse
    from starlette.routing import Route

    from app.api.rate_limit import RateLimitMiddleware
    from redis.exceptions import RedisError

    async def hello(request):
        return JSONResponse({"ok": True})

    class DownRedis:
        async def eval(self, *a, **k):
            raise RedisError("down")

        async def ttl(self, *a, **k):
            raise RedisError("down")

        async def aclose(self):
            return None

    app = Starlette(routes=[Route("/api/crawls", hello)])
    middleware = RateLimitMiddleware(app, limit=1, window_seconds=60)
    monkeypatch.setattr(middleware, "_redis", DownRedis())
    transport = ASGITransport(app=middleware)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        assert (await ac.get("/api/crawls")).status_code == 200


# ---------------------------------------------------------------------------
# Follow-up fix-up (20 Dec 2026): crawl.status_changed payload must carry
# the new status, and canonical page_url / findings_count response fields.
# The console reads data.status for its in-place status patch and
# page_url ?? url / findings_count ?? finding_counts.total, so without
# these fields the canonical paths never fire.
# ---------------------------------------------------------------------------


def _crawl_in_status(crawl_uuid, status_value: str) -> Crawl:
    return Crawl(
        id=crawl_uuid,
        target_url="https://example.com",
        target_domain="example.com",
        status=status_value,
    )


def _status_changed_payloads(mock_append) -> list:
    return [
        call.args[3]
        for call in mock_append.call_args_list
        if call.args[2] == "crawl.status_changed"
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "endpoint,from_status,to_status",
    [
        (pause_crawl, "running", "paused"),
        (resume_crawl, "paused", "running"),
        (cancel_crawl, "running", "cancelled"),
    ],
)
async def test_control_status_changed_carries_status(endpoint, from_status, to_status):
    """Control endpoints: crawl.status_changed payload includes status == to."""
    crawl_id = "test-crawl-01"
    crawl_uuid = resolve_crawl_uuid(crawl_id)
    crawl = _crawl_in_status(crawl_uuid, from_status)

    session = AsyncMock()
    session.add = MagicMock()
    session.commit = AsyncMock()
    session.flush = AsyncMock()
    res = MagicMock()
    res.scalar_one_or_none.return_value = crawl
    session.execute.return_value = res

    redis = AsyncMock()

    with patch(
        "app.api.routes.control.append_crawl_event", new_callable=AsyncMock
    ) as mock_append:
        result = await endpoint(crawl_id, db=session, redis=redis)

    assert result.current_status == to_status
    payloads = _status_changed_payloads(mock_append)
    assert len(payloads) == 1
    assert payloads[0] == {
        "crawl_id": crawl_id,
        "from": from_status,
        "to": to_status,
        "status": to_status,
    }


@pytest.mark.asyncio
async def test_consolidation_status_changed_carries_status():
    """consolidate_crawl: crawl.status_changed payload includes status == finished."""
    crawl_uuid = uuid.uuid4()
    crawl_id = "test-crawl-01"
    mock_session = AsyncMock()

    mock_pages_res = MagicMock()
    mock_pages_res.scalar_one.return_value = 2
    mock_failed_res = MagicMock()
    mock_failed_res.scalar_one.return_value = 0
    mock_dropped_res = MagicMock()
    mock_dropped_res.scalar_one.return_value = 1
    # Auto-embed step: pages with unembedded chunks at the current
    # chunker version, reported next to pages_processed.
    mock_unembedded_res = MagicMock()
    mock_unembedded_res.scalar_one.return_value = 0
    # N5: inventory_counts() aggregate runs after the dropped count.
    mock_inventory_res = MagicMock()
    mock_inventory_res.all.return_value = [("processed", None, 2)]
    mock_contacts_res = MagicMock()
    mock_contacts_res.all.return_value = [
        ("email", "info@example.com", 2),
        ("phone", "+1234567890", 1),
    ]
    meta = {
        "seo": {
            "title": "Home",
            "meta_description": "Welcome home",
            "schema_types": ["Organization"],
            "headings": {"h1_count": 1},
            "images": {"total": 4, "missing_alt": 1},
        },
        "security": {"security_score": 80, "missing_headers": []},
    }
    mock_pages_data_res = MagicMock()
    mock_pages_data_res.all.return_value = [
        (1, "https://example.com", meta),
        (2, "https://example.com/about", meta),
    ]
    mock_links_res = MagicMock()
    mock_links_res.all.return_value = [(1, "https://example.com/#section")]
    mock_crawl_res = MagicMock()
    mock_crawl_res.scalar_one_or_none.return_value = Crawl(
        id=crawl_uuid,
        target_url="https://example.com",
        status="running",
        config={"crawl_id": crawl_id},
    )
    mock_session.execute.side_effect = [
        mock_pages_res,
        mock_failed_res,
        mock_dropped_res,
        mock_unembedded_res,
        mock_inventory_res,
        mock_contacts_res,
        mock_pages_data_res,
        mock_links_res,
        mock_crawl_res,
        MagicMock(),  # update Crawl
        MagicMock(),  # insert crawl.status_changed event
        MagicMock(),  # pg_notify wake-up (status_changed)
        MagicMock(),  # insert crawl.completed event
        MagicMock(),  # pg_notify wake-up (completed)
    ]

    with patch(
        "app.consolidation.append_crawl_event", new_callable=AsyncMock
    ) as mock_append:
        await consolidate_crawl(mock_session, crawl_uuid, crawl_id)

    payloads = _status_changed_payloads(mock_append)
    assert len(payloads) == 1
    assert payloads[0]["from"] == "running"
    assert payloads[0]["to"] == "finished"
    assert payloads[0]["status"] == "finished"


class _FakeSessionCM:
    """Minimal async context manager yielding a canned session."""

    def __init__(self, session):
        self.session = session

    async def __aenter__(self):
        return self.session

    async def __aexit__(self, *args):
        return False


@pytest.mark.asyncio
async def test_orchestrator_consolidating_status_changed_carries_status():
    """_run_crawl_consolidation: the -> consolidating transition carries status."""
    crawl_uuid = uuid.uuid4()
    crawl_id = str(crawl_uuid)
    crawl = _crawl_in_status(crawl_uuid, "running")

    session = AsyncMock()
    session.add = MagicMock()
    session.commit = AsyncMock()
    session.flush = AsyncMock()
    res = MagicMock()
    res.scalar_one_or_none.return_value = crawl
    session.execute.return_value = res

    with (
        patch(
            "app.orchestrator.async_session_factory",
            return_value=_FakeSessionCM(session),
        ),
        patch(
            "app.orchestrator.append_crawl_event", new_callable=AsyncMock
        ) as mock_append,
        patch(
            "app.orchestrator.consolidate_crawl",
            new_callable=AsyncMock,
            return_value={},
        ),
    ):
        await _run_crawl_consolidation(crawl_id, redis=AsyncMock())

    payloads = _status_changed_payloads(mock_append)
    assert len(payloads) == 1
    assert payloads[0] == {
        "crawl_id": crawl_id,
        "from": "running",
        "to": "consolidating",
        "status": "consolidating",
    }


@pytest.mark.asyncio
async def test_finding_response_page_url_from_page_row():
    """page_url comes from the page row; falls back to the finding url."""
    crawl_uuid = uuid.uuid4()
    f = AuditFinding(
        id="1:seo.missing_h1",
        rule_id="seo.missing_h1",
        crawl_id=crawl_uuid,
        page_id=1,
        url="https://example.com/finding-url",
        category="seo",
        severity="critical",
        canvas_zone="head",
        explanation="No H1 found",
        evidence={},
        status="open",
        detected_at=datetime.datetime.now(datetime.UTC),
    )

    joined = finding_response(f, {1: "https://example.com/page-url"})
    assert joined.url == "https://example.com/finding-url"
    assert joined.page_url == "https://example.com/page-url"

    missing_page = finding_response(f, {})
    assert missing_page.page_url == "https://example.com/finding-url"


@pytest.mark.asyncio
async def test_fetch_page_urls_batches_one_query():
    """fetch_page_urls returns {page_id: url} from a single execute."""
    session = AsyncMock()
    res = MagicMock()
    res.all.return_value = [(1, "https://example.com/"), (2, "https://example.com/about")]
    session.execute.return_value = res

    assert await fetch_page_urls(session, [1, 2, 2, None]) == {
        1: "https://example.com/",
        2: "https://example.com/about",
    }
    session.execute.assert_called_once()

    assert await fetch_page_urls(session, []) == {}
    assert session.execute.call_count == 1  # no query for empty input


@pytest.mark.asyncio
async def test_list_pages_findings_count_matches_total(
    client: AsyncClient, mock_db_session: AsyncMock
):
    """PageSummaryItem.findings_count equals finding_counts['total']."""
    crawl_id = "test-crawl-01"
    crawl_uuid = resolve_crawl_uuid(crawl_id)

    p1 = Page(
        id=1,
        crawl_id=crawl_uuid,
        url="https://example.com/",
        canonical_url="https://example.com",
        status_code=200,
        markdown_file_id="md_123",
        markdown_byte_size=3000,
        markdown_token_count=750,
    )
    findings = [
        AuditFinding(
            id=f"1:seo.rule{i}",
            rule_id=f"seo.rule{i}",
            category="seo",
            severity="critical" if i == 0 else "warning",
            canvas_zone="head",
            explanation=f"Issue {i}",
            evidence={},
            status="open",
        )
        for i in range(2)
    ]
    p1.findings = findings

    mock_crawl_res = MagicMock()
    mock_crawl_res.scalar_one_or_none.return_value = crawl_uuid
    mock_count_res = MagicMock()
    mock_count_res.scalar_one.return_value = 1
    mock_pages_res = MagicMock()
    mock_pages_res.scalars.return_value.all.return_value = [p1]
    mock_db_session.execute.side_effect = [
        mock_crawl_res,
        mock_count_res,
        mock_pages_res,
    ]

    resp = await client.get(f"/api/crawls/{crawl_id}/pages")
    assert resp.status_code == 200
    item = resp.json()["pages"][0]
    assert item["finding_counts"]["total"] == 2
    assert item["findings_count"] == 2
