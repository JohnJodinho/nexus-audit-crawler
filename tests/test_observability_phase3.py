"""Phase 3 Part B observability tests (spec §B.6, tests 1-10).

Backend: ``tests/test_observability_phase3.py``. Frontend tests 11-12
live in the console repo (``src/lib/observability.test.ts`` and the SSE
test additions in ``src/api/sse.test.ts``).

Conventions: no live services. The durable writer is exercised through
a fake async session factory; fire-and-forget ``emit_event`` calls are
drained with :func:`_drain_observability_events` before asserting.
"""

from __future__ import annotations

import asyncio
import datetime
import time
import uuid
from types import SimpleNamespace
from typing import AsyncGenerator
from unittest.mock import AsyncMock, MagicMock, patch

import fakeredis.aioredis
import pytest
import pytest_asyncio
from fastapi import Request
from httpx import ASGITransport, AsyncClient

import app.observability as observability
from app.api.app import create_app
from app.api.auth import Principal, require_authenticated_principal
from app.api.deps import get_db, get_redis
from app.db.migrations import _MIGRATIONS, _add_system_logs
from app.models.schema import SystemLog


# ---------------------------------------------------------------------------
# Fakes
# ---------------------------------------------------------------------------


class FakeSession:
    """Async session recording added rows and executed statements."""

    def __init__(self) -> None:
        self.added: list = []
        self.statements: list = []
        self.execute_result = None

    def add(self, obj) -> None:
        self.added.append(obj)

    async def commit(self) -> None:
        return None

    async def execute(self, statement, *_args, **_kwargs):
        self.statements.append(statement)
        if self.execute_result is not None:
            return self.execute_result
        result = MagicMock()
        result.scalars.return_value.all.return_value = []
        return result

    def begin(self):
        session = self

        class _Tx:
            async def __aenter__(self):
                return session

            async def __aexit__(self, *_args):
                return None

        return _Tx()

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_args):
        return None


class FakeSessionFactory:
    """Session factory whose sessions share one row store."""

    def __init__(self) -> None:
        self.sessions: list[FakeSession] = []
        self.rows: list = []

    def __call__(self):
        session = FakeSession()
        orig_add = session.add

        def _add(obj):
            self.rows.append(obj)
            return orig_add(obj)

        session.add = _add  # type: ignore[method-assign]
        self.sessions.append(session)
        return session


class BrokenSessionFactory:
    """Factory whose session commit always fails (fail-open test)."""

    def __call__(self):
        session = FakeSession()

        async def _boom():
            raise RuntimeError("database is down")

        session.commit = _boom  # type: ignore[method-assign]
        return session


async def _drain_observability_events() -> None:
    """Await any fire-and-forget observability tasks still pending."""
    current = asyncio.current_task()
    pending = [
        task for task in asyncio.all_tasks()
        if task is not current and not task.done()
    ]
    if pending:
        await asyncio.gather(*pending, return_exceptions=True)


# ---------------------------------------------------------------------------
# 1. Migration 3 applies on an empty DB and is idempotent
# ---------------------------------------------------------------------------


def test_migration_3_registered_and_idempotent_sql():
    versions = {version: name for version, name, _ in _MIGRATIONS}
    assert versions[3] == "add_system_logs"

    class RecordingConnection:
        def __init__(self) -> None:
            self.statements: list[str] = []

        def execute(self, statement):
            self.statements.append(str(statement))

    connection = RecordingConnection()
    _add_system_logs(connection)
    first_run = list(connection.statements)
    _add_system_logs(connection)
    second_run = connection.statements[len(first_run):]
    # Re-running applies the same idempotent statements and nothing else.
    assert first_run == second_run
    joined = "\n".join(first_run)
    assert "CREATE TABLE IF NOT EXISTS public.system_logs" in joined
    assert "ix_system_logs_created_at" in joined
    assert "ix_system_logs_component_event" in joined
    assert "ix_system_logs_crawl" in joined
    assert "ix_system_logs_level" in joined
    assert "level" in joined and "component" in joined and "event_type" in joined


# ---------------------------------------------------------------------------
# 2. Writer fails open
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_record_event_fails_open_with_broken_session_factory():
    # Must return False, never raise — a dead Supabase must not take
    # down the API (and must not raise out of emit_event either).
    assert await observability.record_event(
        "ERROR", "health", "health_check", "probe",
        session_factory=BrokenSessionFactory(),
    ) is False
    task = observability.emit_event(
        "ERROR", "health", "health_check", "probe",
        session_factory=BrokenSessionFactory(),
    )
    assert task is not None
    await _drain_observability_events()


# ---------------------------------------------------------------------------
# 3. Redaction
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_redaction_never_persists_secrets():
    factory = FakeSessionFactory()
    fake_redis_url = "rediss://user:FAKE-PASSWORD-123@fake-host.example:6379/0"
    await observability.record_event(
        "ERROR",
        "appwrite",
        "appwrite_upload_failed",
        f"Upload failed for {fake_redis_url} with Bearer FAKE-BEARER-TOKEN-123",
        details={
            "redis_url": fake_redis_url,
            "api_key": "FAKE-API-KEY-123",
            "auth_token": "FAKE-AUTH-TOKEN-123",
            "operation": "upload_markdown",
            "file_id_prefix": "md_abcdef",
        },
        session_factory=factory,
    )
    assert len(factory.rows) == 1
    row = factory.rows[0]
    assert isinstance(row, SystemLog)
    blob = repr(row.details) + row.message
    assert "FAKE-PASSWORD-123" not in blob
    assert "FAKE-API-KEY-123" not in blob
    assert "FAKE-AUTH-TOKEN-123" not in blob
    assert "FAKE-BEARER-TOKEN-123" not in blob
    assert "api_key" not in row.details
    assert "auth_token" not in row.details
    # The host survives, redacted; the password does not.
    assert row.details["redis_url"] == "rediss://fake-host.example:6379/0"
    assert "[REDACTED]" in row.message


# ---------------------------------------------------------------------------
# 4. Health recording: change-only + failure + heartbeat
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_health_recording_change_only_failure_and_heartbeat():
    observability.reset_health_recording()
    factory = FakeSessionFactory()
    healthy = {
        "redis": {"status": "ok", "detail": "redis://localhost:6379"},
        "postgres": {"status": "ok", "detail": "SELECT 1 succeeded"},
        "appwrite": {"status": "ok", "detail": "bucket reachable"},
    }
    assert await observability.maybe_record_health(healthy, session_factory=factory) is True
    assert len(factory.rows) == 1
    # Identical consecutive healthy probes do not write a row.
    assert await observability.maybe_record_health(healthy, session_factory=factory) is False
    assert len(factory.rows) == 1
    # A failed probe writes a row.
    degraded = dict(healthy)
    degraded["redis"] = {"status": "error", "detail": "ConnectionError"}
    assert await observability.maybe_record_health(degraded, session_factory=factory) is True
    assert len(factory.rows) == 2
    assert factory.rows[1].level == "ERROR"
    # Heartbeat: identical healthy probes write again after 60 s.
    observability._last_health_recorded_at = time.monotonic() - 61  # noqa: SLF001 - test hook
    assert await observability.maybe_record_health(healthy, session_factory=factory) is True
    assert len(factory.rows) == 3


# ---------------------------------------------------------------------------
# 5. SSE disconnect: one row, frame count, positive duration
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_sse_disconnect_records_one_row_with_frame_count(monkeypatch):
    import app.api.routes.events as event_route

    factory = FakeSessionFactory()
    monkeypatch.setattr(observability, "get_sessionmaker", lambda: factory)

    from app.models.schema import CrawlApiEvent

    events = [
        CrawlApiEvent(id=1, crawl_id=None, event_type="crawl.progress", payload={}),
        CrawlApiEvent(id=2, crawl_id=None, event_type="crawl.progress", payload={}),
        CrawlApiEvent(id=3, crawl_id=None, event_type="page.available", payload={}),
    ]

    class EventSession(FakeSession):
        def __init__(self, rows):
            super().__init__()
            self._rows = rows

        async def execute(self, _statement, *_args, **_kwargs):
            result = MagicMock()
            result.scalars.return_value.all.return_value = self._rows
            return result

    calls = {"n": 0}

    class EventFactory:
        def __call__(self):
            calls["n"] += 1
            # First read returns the frames; later reads return nothing so
            # the generator waits — the test then closes the stream.
            return EventSession(list(events) if calls["n"] == 1 else [])

    stream = event_route._event_stream(
        None,
        asyncio.Event(),
        None,
        EventFactory(),
        None,
        0,
        ready_cursor=None,
        resync_required=False,
        crawl_id="crawl-test",
    )
    frames = []
    async for frame in stream:
        frames.append(frame)
        if len(frames) == 3:
            await stream.aclose()
            break
    assert len(frames) == 3
    await _drain_observability_events()
    assert len(factory.rows) == 1
    row = factory.rows[0]
    assert row.event_type == "sse_disconnect"
    assert row.component == "sse"
    assert row.details["frames_sent"] == 3
    assert row.details["duration_seconds"] > 0
    assert row.details["reason"] == "client_disconnect"


# ---------------------------------------------------------------------------
# 6. Appwrite failure: row written, persistence caller still raises
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_appwrite_upload_failure_records_row_and_still_raises(monkeypatch):
    from app.storage.appwrite_client import AppwriteStorageClient

    factory = FakeSessionFactory()
    monkeypatch.setattr(observability, "get_sessionmaker", lambda: factory)
    client = AppwriteStorageClient(
        endpoint="https://example.invalid",
        project_id="project",
        api_key="key",
        bucket_id="bucket",
    )

    def _boom(*_args, **_kwargs):
        raise RuntimeError("appwrite is down")

    monkeypatch.setattr(client, "_sync_upload", _boom)
    with pytest.raises(RuntimeError, match="appwrite is down"):
        await client.upload_markdown(
            crawl_id="crawl-test",
            fingerprint="a" * 64,
            markdown_text="# hi",
        )
    await _drain_observability_events()
    assert len(factory.rows) == 1
    row = factory.rows[0]
    assert row.event_type == "appwrite_upload_failed"
    assert row.details["operation"] == "upload_markdown"
    assert row.details["file_id_prefix"] == "md_" + "a" * 5
    assert row.details["error_class"] == "RuntimeError"

    # The persistence caller still raises (P0-1 behaviour preserved):
    # a failed upload is never persisted as a success.
    from app.persistence_worker import process_result_message

    mock_session = AsyncMock()
    mock_session.add = MagicMock()
    mock_result = MagicMock()
    from app.models.schema import Crawl

    mock_result.scalar_one_or_none.return_value = Crawl(
        id=uuid.uuid4(), target_url="https://example.com", target_domain="example.com"
    )
    mock_result.scalar_one.return_value = 42
    mock_session.execute.return_value = mock_result
    payload = {
        "url": "https://example.com/about/",
        "raw_markdown": "# About",
        "domain": "example.com",
    }
    with patch(
        "app.persistence_worker.storage_client.upload_markdown",
        new_callable=AsyncMock,
    ) as mock_upload:
        mock_upload.side_effect = RuntimeError("appwrite is down")
        with pytest.raises(RuntimeError, match="appwrite is down"):
            await process_result_message(mock_session, "crawl-test", "msg-1", payload)


# ---------------------------------------------------------------------------
# 7. Dispatch: False dispatch writes in_process row when fallback runs
# ---------------------------------------------------------------------------


@pytest_asyncio.fixture
async def fake_redis_client():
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
async def api_client(mock_db_session: AsyncMock, fake_redis_client) -> AsyncGenerator[AsyncClient, None]:
    app = create_app()

    async def override_get_db():
        yield mock_db_session

    async def override_get_redis():
        yield fake_redis_client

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


@pytest.mark.asyncio
async def test_dispatch_false_writes_in_process_row(
    api_client: AsyncClient, mock_db_session: AsyncMock, fake_redis_client, monkeypatch
):
    mock_res = MagicMock()
    mock_res.scalars.return_value.first.return_value = None
    mock_db_session.execute.return_value = mock_res
    calls: list[dict] = []

    def _capture(level, component, event_type, message, details=None, **kwargs):
        calls.append({"level": level, "component": component, "event_type": event_type, "details": details or {}})

    monkeypatch.setattr(observability, "emit_event", _capture)
    monkeypatch.setattr(
        "app.api.routes.crawls.dispatch_github_crawler",
        AsyncMock(return_value=False),
    )
    monkeypatch.setattr(
        "app.main.run_workers_for_crawl", AsyncMock(return_value=None)
    )
    resp = await api_client.post(
        "/api/crawls",
        json={"url": "https://audit-target.com/", "config": {"worker_count": 2}},
    )
    assert resp.status_code == 201
    dispatch_rows = [c for c in calls if c["event_type"] == "crawl_dispatch"]
    assert len(dispatch_rows) == 1
    row = dispatch_rows[0]
    assert row["details"]["dispatch"] == "in_process"
    assert row["details"]["worker_count"] == 2
    assert "redis_host" in row["details"]


# ---------------------------------------------------------------------------
# 8. Consolidation duplicate: skipped row, no second finished pair
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_consolidation_duplicate_writes_skipped_row(monkeypatch):
    import app.orchestrator as orchestrator

    calls: list[dict] = []

    def _capture(level, component, event_type, message, details=None, **kwargs):
        calls.append({"event_type": event_type, "details": details or {}})

    monkeypatch.setattr(observability, "emit_event", _capture)
    crawl_uuid = uuid.uuid4()
    finished_crawl = SimpleNamespace(
        id=crawl_uuid, status="finished", config={"consolidation": {"pages_processed": 6}}
    )

    class _Result:
        def scalar_one_or_none(self):
            return finished_crawl

    class _Session:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return None

        async def execute(self, *_args, **_kwargs):
            return _Result()

    monkeypatch.setattr(
        orchestrator, "async_session_factory", lambda: _Session()
    )
    consolidate = AsyncMock()
    monkeypatch.setattr(orchestrator, "consolidate_crawl", consolidate)
    append = AsyncMock()
    monkeypatch.setattr(orchestrator, "append_crawl_event", append)

    report = await orchestrator._run_crawl_consolidation("crawl-test", redis=None)
    assert report == {"pages_processed": 6}
    # No second consolidation ran, no second finished event pair emitted.
    consolidate.assert_not_called()
    append.assert_not_called()
    skipped = [c for c in calls if c["event_type"] == "consolidation_skipped"]
    assert len(skipped) == 1
    assert skipped[0]["details"]["status"] == "finished"


# ---------------------------------------------------------------------------
# 9. Retention: system_logs older than 90 days deleted, newer kept
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_retention_deletes_system_logs_older_than_90_days(monkeypatch):
    import datetime as _dt

    import app.api.maintenance as maintenance

    assert maintenance._SYSTEM_LOG_RETENTION == _dt.timedelta(days=90)  # noqa: SLF001
    session = AsyncMock()

    class Transaction:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return None

    session.begin = MagicMock(return_value=Transaction())

    class SessionFactory:
        def __call__(self):
            return self

        async def __aenter__(self):
            return session

        async def __aexit__(self, *_args):
            return None

    monkeypatch.setattr(maintenance, "get_sessionmaker", lambda: SessionFactory())
    await maintenance.cleanup_expired_api_records()
    assert session.execute.await_count == 3
    table_names = [
        statement.table.name
        for statement in (call.args[0] for call in session.execute.await_args_list)
    ]
    assert table_names == ["api_action_audit", "crawl_api_events", "system_logs"]
    system_log_delete = session.execute.await_args_list[2].args[0]
    assert "system_logs" in str(system_log_delete.compile())
    assert "created_at" in str(system_log_delete.compile())


# ---------------------------------------------------------------------------
# 10. Login timing: slow login records per-stage timings
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_login_timing_records_per_stage_timings(monkeypatch):
    import app.api.routes.auth as auth_route

    calls: list[dict] = []

    def _capture(level, component, event_type, message, details=None, **kwargs):
        calls.append({"event_type": event_type, "details": details or {}})

    monkeypatch.setattr(auth_route, "emit_event", _capture)
    monkeypatch.setattr(auth_route, "ensure_auth_configured", lambda: None)

    async def _slow_limit(_request):
        await asyncio.sleep(0.01)

    monkeypatch.setattr(auth_route, "enforce_login_rate_limit", _slow_limit)

    def _slow_verify(_username, _password):
        time.sleep(0.05)
        return "operator"

    monkeypatch.setattr(auth_route, "verify_operator_credentials", _slow_verify)
    monkeypatch.setattr(
        auth_route, "issue_access_token", lambda subject, scope="full": "fake-token"
    )

    from fastapi import Response
    from app.api.routes.auth import LoginRequest

    scope = {
        "type": "http",
        "method": "POST",
        "path": "/api/auth/login",
        "headers": [],
        "client": ("127.0.0.1", 1234),
    }
    request = Request(scope)
    response = Response()
    result = await auth_route.login(
        LoginRequest(username="operator", password="a-very-long-password"),
        request,
        response,
    )
    assert result.access_token == "fake-token"
    completed = [c for c in calls if c["event_type"] == "login_completed"]
    assert len(completed) == 1
    details = completed[0]["details"]
    assert details["outcome"] == "ok"
    assert details["duration_ms"] >= 50
    assert details["rate_limit_ms"] is not None and details["rate_limit_ms"] >= 5
    assert details["password_verify_ms"] is not None and details["password_verify_ms"] >= 40


# ---------------------------------------------------------------------------
# B.5 endpoint: POST /api/telemetry/client-events
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_client_events_endpoint_accepts_and_rejects(api_client: AsyncClient, monkeypatch):
    import app.api.routes.client_events as client_events

    calls: list[dict] = []

    def _capture(level, component, event_type, message, details=None, **kwargs):
        calls.append({"event_type": event_type, "component": component, "details": details or {}})

    monkeypatch.setattr(client_events, "emit_event", _capture)
    resp = await api_client.post(
        "/api/telemetry/client-events",
        json={
            "event_type": "sse_disconnect",
            "crawl_id": "crawl-test",
            "duration_seconds": 12.5,
            "retry_count": 2,
        },
    )
    assert resp.status_code == 202
    assert resp.json()["event_type"] == "sse_disconnect"
    assert len(calls) == 1
    assert calls[0]["component"] == "console"
    assert calls[0]["details"]["duration_seconds"] == 12.5
    assert calls[0]["details"]["retry_count"] == 2

    bad = await api_client.post(
        "/api/telemetry/client-events",
        json={"event_type": "not_a_real_event"},
    )
    assert bad.status_code == 422
    assert len(calls) == 1


@pytest.mark.asyncio
async def test_client_events_endpoint_requires_auth():
    app = create_app()
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        resp = await ac.post(
            "/api/telemetry/client-events",
            json={"event_type": "sse_disconnect"},
        )
    assert resp.status_code == 401
